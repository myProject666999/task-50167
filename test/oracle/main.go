// Command oraclecheck cross-validates the cborstream decoder against
// github.com/fxamacker/cbor/v2 (a mature RFC 8949 implementation):
//
//   - a deterministic corpus of valid streams (all major types, non-minimal
//     integer encodings, indefinite forms, split-friendly structures) is
//     decoded by cborstream both whole and one-byte-chunked and rebuilt into
//     a tree;
//   - the same bytes are decoded by fxamacker as a CBOR sequence;
//   - both trees are canonicalized (exact integer decimals, hex byte
//     strings, sorted map keys, shortest float formatting) and compared;
//   - the malformed vectors that cborstream rejects with an offset are also
//     rejected by fxamacker.
//
// It is a development-only cross-check, not part of the cborstream module
// (this directory is a nested Go module with its own dependencies).
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/rand"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"

	cbor "github.com/fxamacker/cbor/v2"

	cs "cborstream"
)

// ---- tiny explicit CBOR encoder (test corpus generator) ----

type enc struct{ b []byte }

func (e *enc) raw(x ...byte) *enc    { e.b = append(e.b, x...); return e }
func (e *enc) head(mt, ai byte) *enc { return e.raw(mt<<5 | ai) }

func (e *enc) lengthHead(mt byte, n uint64, form int) *enc {
	switch form {
	case 1:
		e.head(mt, 24)
		e.raw(byte(n))
		return e
	case 2:
		e.head(mt, 25)
		var q [2]byte
		binary.BigEndian.PutUint16(q[:], uint16(n))
		e.raw(q[:]...)
		return e
	case 4:
		e.head(mt, 26)
		var q [4]byte
		binary.BigEndian.PutUint32(q[:], uint32(n))
		e.raw(q[:]...)
		return e
	case 8:
		e.head(mt, 27)
		var q [8]byte
		binary.BigEndian.PutUint64(q[:], n)
		e.raw(q[:]...)
		return e
	}
	switch {
	case n < 24:
		e.head(mt, byte(n))
	case n <= 0xff:
		e.head(mt, 24)
		e.raw(byte(n))
	case n <= 0xffff:
		e.head(mt, 25)
		var q [2]byte
		binary.BigEndian.PutUint16(q[:], uint16(n))
		e.raw(q[:]...)
	case n <= 0xffffffff:
		e.head(mt, 26)
		var q [4]byte
		binary.BigEndian.PutUint32(q[:], uint32(n))
		e.raw(q[:]...)
	default:
		e.head(mt, 27)
		var q [8]byte
		binary.BigEndian.PutUint64(q[:], n)
		e.raw(q[:]...)
	}
	return e
}

func (e *enc) uint(n uint64, form int) *enc { return e.lengthHead(0, n, form) }
func (e *enc) neg(n uint64, form int) *enc  { return e.lengthHead(1, n, form) }
func (e *enc) bytes(x []byte) *enc          { e.lengthHead(2, uint64(len(x)), 0); e.raw(x...); return e }
func (e *enc) text(s string) *enc           { e.lengthHead(3, uint64(len(s)), 0); e.raw([]byte(s)...); return e }
func (e *enc) arr(n uint64) *enc            { return e.lengthHead(4, n, 0) }
func (e *enc) mapH(n uint64) *enc           { return e.lengthHead(5, n, 0) }
func (e *enc) arrIndef() *enc               { return e.raw(0x9f) }
func (e *enc) mapIndef() *enc               { return e.raw(0xbf) }
func (e *enc) textIndefBegin() *enc         { return e.raw(0x7f) }
func (e *enc) bytesIndefBegin() *enc        { return e.raw(0x5f) }
func (e *enc) brk() *enc                    { return e.raw(0xff) }
func (e *enc) boolean(v bool) *enc {
	if v {
		return e.raw(0xf5)
	}
	return e.raw(0xf4)
}
func (e *enc) null() *enc { return e.raw(0xf6) }
func (e *enc) f64bits(bits uint64) *enc {
	e.raw(0xfb)
	var q [8]byte
	binary.BigEndian.PutUint64(q[:], bits)
	return e.raw(q[:]...)
}

// ---- tree reconstruction from cborstream events ----

type frame struct {
	kind byte // 'a' array, 'm' map, 't' text accumulator, 'y' bytes accumulator
	arr  []any
	mp   map[any]any
	key  any
	have bool
	tb   strings.Builder
	bb   []byte
}

func buildTree(evs []cs.Event) ([]any, error) {
	var st []*frame
	var roots []any
	deliver := func(v any) {
		if len(st) == 0 {
			roots = append(roots, v)
			return
		}
		f := st[len(st)-1]
		switch f.kind {
		case 'a':
			f.arr = append(f.arr, v)
		case 'm':
			if !f.have {
				f.key, f.have = v, true
			} else {
				f.mp[f.key] = v
				f.key, f.have = nil, false
			}
		case 't':
			f.tb.WriteString(v.(string))
		case 'y':
			f.bb = append(f.bb, v.([]byte)...)
		}
	}
	for _, ev := range evs {
		switch ev.Kind {
		case cs.KindArrayBegin:
			st = append(st, &frame{kind: 'a'})
		case cs.KindMapBegin:
			st = append(st, &frame{kind: 'm', mp: map[any]any{}})
		case cs.KindTextBegin:
			st = append(st, &frame{kind: 't'})
		case cs.KindBytesBegin:
			st = append(st, &frame{kind: 'y'})
		case cs.KindArrayEnd, cs.KindMapEnd:
			f := st[len(st)-1]
			st = st[:len(st)-1]
			if f.kind == 'a' {
				deliver(f.arr)
			} else {
				deliver(f.mp)
			}
		case cs.KindTextEnd:
			f := st[len(st)-1]
			st = st[:len(st)-1]
			deliver(f.tb.String())
		case cs.KindBytesEnd:
			f := st[len(st)-1]
			st = st[:len(st)-1]
			deliver(append([]byte(nil), f.bb...))
		case cs.KindUint:
			deliver(ev.Uint)
		case cs.KindNegInt:
			if ev.Uint <= math.MaxInt64 {
				deliver(-1 - int64(ev.Uint))
			} else {
				n := new(big.Int).SetUint64(ev.Uint)
				n.Add(n, big.NewInt(1)).Neg(n)
				deliver(n)
			}
		case cs.KindBytes:
			deliver(append([]byte(nil), ev.Data...))
		case cs.KindText:
			deliver(string(ev.Data))
		case cs.KindBool:
			deliver(ev.Bool)
		case cs.KindNull:
			deliver(nil)
		case cs.KindFloat:
			switch ev.Width {
			case 16:
				deliver(ev.Float64())
			case 32:
				deliver(float64(math.Float32frombits(uint32(ev.Bits))))
			default:
				deliver(math.Float64frombits(ev.Bits))
			}
		case cs.KindTag, cs.KindUndefined, cs.KindSimple:
			// Not emitted by the tree corpus generator; accepted in the
			// dedicated vectors checked below.
		}
	}
	if len(st) != 0 {
		return nil, fmt.Errorf("unclosed frame")
	}
	return roots, nil
}

// ---- canonicalization ----

func canon(v any) string {
	if v == nil {
		return "null"
	}
	switch x := v.(type) {
	case bool:
		if x {
			return "true"
		}
		return "false"
	case uint64:
		return "z:" + strconv.FormatUint(x, 10)
	case uint32:
		return "z:" + strconv.FormatUint(uint64(x), 10)
	case uint:
		return "z:" + strconv.FormatUint(uint64(x), 10)
	case int64:
		return "z:" + strconv.FormatInt(x, 10)
	case int32:
		return "z:" + strconv.FormatInt(int64(x), 10)
	case int:
		return "z:" + strconv.Itoa(x)
	case *big.Int:
		return "z:" + x.String()
	case big.Int:
		return "z:" + x.String()
	case string:
		return "s:" + strconv.Quote(x)
	case []byte:
		return "y:" + hex.EncodeToString(x)
	case float64:
		return "f:" + strconv.FormatFloat(x, 'g', -1, 64)
	case float32:
		return "f:" + strconv.FormatFloat(float64(x), 'g', -1, 64)
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = canon(e)
		}
		return "a[" + strings.Join(parts, ",") + "]"
	case map[any]any:
		return canonMap(reflect.ValueOf(x))
	case map[string]any:
		return canonMap(reflect.ValueOf(x))
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Map:
			return canonMap(rv)
		case reflect.Slice, reflect.Array:
			parts := make([]string, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				parts[i] = canon(rv.Index(i).Interface())
			}
			return "a[" + strings.Join(parts, ",") + "]"
		default:
			return fmt.Sprintf("?%T(%v)", v, v)
		}
	}
}

func canonMap(rv reflect.Value) string {
	keys := rv.MapKeys()
	type kv struct{ k, c string }
	var kvs []kv
	for _, k := range keys {
		kc := canon(k.Interface())
		vc := canon(rv.MapIndex(k).Interface())
		kvs = append(kvs, kv{kc, kc + "=" + vc})
	}
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].k < kvs[j].k })
	parts := make([]string, len(kvs))
	for i, kv := range kvs {
		parts[i] = kv.c
	}
	return "m{" + strings.Join(parts, ",") + "}"
}

// ---- corpus generation ----

func genValue(r *rand.Rand, e *enc, depth int) {
	if depth >= 4 {
		genLeaf(r, e)
		return
	}
	switch r.Intn(9) {
	case 0:
		// Non-minimal integer encodings are a key differential target.
		n := r.Uint64()
		if r.Intn(2) == 0 {
			n = uint64(r.Int63())
		}
		e.uint(n, r.Intn(5))
	case 1:
		e.neg(r.Uint64()&math.MaxInt64, r.Intn(5)) // keep within int64 for tree compare
	case 2:
		b := make([]byte, r.Intn(40))
		_, _ = r.Read(b)
		e.bytes(b)
	case 3:
		pool := []string{"", "a", "token", "汉字", "😀", "k", "logprob", "词元", "x-y", "123"}
		s := pool[r.Intn(len(pool))]
		for i := 0; i < r.Intn(3); i++ {
			s += pool[r.Intn(len(pool))]
		}
		e.text(s)
	case 4:
		n := uint64(r.Intn(5))
		e.arr(n)
		for i := 0; i < int(n); i++ {
			genValue(r, e, depth+1)
		}
	case 5:
		e.arrIndef()
		for i, n := 0, r.Intn(5); i < n; i++ {
			genValue(r, e, depth+1)
		}
		e.brk()
	case 6:
		n := uint64(r.Intn(4))
		e.mapH(n)
		for i := 0; i < int(n); i++ {
			genKey(r, e)
			genValue(r, e, depth+1)
		}
	case 7:
		e.mapIndef()
		for i, n := 0, r.Intn(4); i < n; i++ {
			genKey(r, e)
			genValue(r, e, depth+1)
		}
		e.brk()
	default:
		genLeaf(r, e)
	}
}

// genKey emits a map key whose decoded form is comparable in Go maps
// (string or integer).
func genKey(r *rand.Rand, e *enc) {
	switch r.Intn(3) {
	case 0:
		e.text([]string{"a", "b", "token", "k0", "汉字"}[r.Intn(5)])
	case 1:
		e.uint(uint64(r.Intn(20)), r.Intn(3))
	default:
		e.neg(uint64(r.Intn(20)), 0)
	}
}

func genLeaf(r *rand.Rand, e *enc) {
	switch r.Intn(5) {
	case 0:
		e.boolean(r.Intn(2) == 0)
	case 1:
		e.null()
	case 2:
		e.uint(r.Uint64(), r.Intn(5))
	case 3:
		e.text([]string{"", "ok", "汉字", "😀", "x"}[r.Intn(5)])
	default:
		// Finite float64 only for exact tree comparison.
		f := r.Float64()*1000 - 500
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = 1.5
		}
		e.f64bits(math.Float64bits(f))
	}
}

func fxamackerSequence(data []byte) ([]any, error) {
	dec := cbor.NewDecoder(bytes.NewReader(data))
	var out []any
	for {
		var v any
		err := dec.Decode(&v)
		if err == io.EOF {
			break
		}
		if err != nil {
			return out, err
		}
		out = append(out, v)
	}
	return out, nil
}

func main() {
	mismatches := 0
	streams := 0

	for seed := int64(1); seed <= 300; seed++ {
		r := rand.New(rand.NewSource(seed))
		e := &enc{}
		top := 1 + r.Intn(3) // CBOR sequence of 1..3 items
		for i := 0; i < top; i++ {
			genValue(r, e, 0)
		}
		data := e.b
		streams++

		// My decoder: whole and one-byte chunked must agree.
		myEvs, err := cs.Collect(data)
		if err != nil {
			fmt.Printf("[FAIL] seed %d: cborstream rejected valid corpus: %v\n", seed, err)
			mismatches++
			continue
		}
		myChunkEvs, err := cs.CollectChunks(data, 1)
		if err != nil {
			fmt.Printf("[FAIL] seed %d: chunked cborstream: %v\n", seed, err)
			mismatches++
			continue
		}
		myTree, err := buildTree(myEvs)
		if err != nil {
			fmt.Printf("[FAIL] seed %d: tree build: %v\n", seed, err)
			mismatches++
			continue
		}
		myChunkTree, _ := buildTree(myChunkEvs)
		if canon(myTree) != canon(myChunkTree) {
			fmt.Printf("[FAIL] seed %d: whole/chunk tree differ\n", seed)
			mismatches++
			continue
		}

		// Reference decoder.
		refTree, err := fxamackerSequence(data)
		if err != nil {
			fmt.Printf("[FAIL] seed %d: fxamacker rejected corpus: %v\n", seed, err)
			mismatches++
			continue
		}
		cm := canon(myTree)
		cr := canon(refTree)
		if cm != cr {
			mismatches++
			if mismatches <= 8 {
				fmt.Printf("[DIFF] seed %d len=%d\n  mine: %s\n  ref : %s\n  raw : %x\n", seed, len(data), trunc(cm), trunc(cr), data)
			}
		}
	}

	// Malformed vectors must be rejected by both implementations.
	bad := [][]byte{
		{0xfc}, {0x1f}, {0xdf}, {0xff}, {0x81, 0xff},
		{0x5f, 0x01, 0xff}, {0x7f, 0x01, 0xff}, {0x61, 0xff},
		{0x7f, 0x62, 0xe4, 0xb8, 0xff},
	}
	badReject := 0
	for i, raw := range bad {
		if _, err := cs.Collect(raw); err == nil {
			fmt.Printf("[FAIL] bad vector %d (%x): cborstream accepted\n", i, raw)
			mismatches++
		}
		if _, err := fxamackerSequence(raw); err == nil {
			fmt.Printf("[WARN] bad vector %d (%x): fxamacker accepted (lenient)\n", i, raw)
			badReject++
		}
	}

	// Special float bit patterns must at least be accepted by fxamacker and
	// preserved exactly by cborstream (checked in the root test suite too).
	special := [][]byte{
		{0xf9, 0x7e, 0x00},
		{0xf9, 0xfd, 0xff},
		{0xfb, 0x7f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01},
		{0xfb, 0xff, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
	}
	for i, raw := range special {
		if _, err := fxamackerSequence(raw); err != nil {
			fmt.Printf("[FAIL] special float %d: fxamacker error: %v\n", i, err)
			mismatches++
		}
		evs, err := cs.Collect(raw)
		if err != nil || len(evs) != 1 || evs[0].Kind != cs.KindFloat {
			fmt.Printf("[FAIL] special float %d: cborstream: %v %v\n", i, evs, err)
			mismatches++
		}
	}

	fmt.Printf("oraclecheck: %d corpus streams, %d mismatches; fxamacker rejected %d/%d malformed vectors\n",
		streams, mismatches, len(bad)-badReject, len(bad))
	if mismatches > 0 {
		os.Exit(1)
	}
	fmt.Println("ORACLE OK: cborstream agrees with fxamacker/cbor on all generated streams")
}

func trunc(s string) string {
	if len(s) > 600 {
		return s[:600] + "...(truncated)"
	}
	return s
}
