package cbor

import (
	"bytes"
	"math"
	"math/big"
	"reflect"
	"testing"

	"cborstream/internal/cborgen"
)

func mustCollect(t *testing.T, data []byte) []Event {
	t.Helper()
	evs, err := Collect(data)
	if err != nil {
		t.Fatalf("Collect(%x) unexpected error: %v", data, err)
	}
	return evs
}

func mustCollectErr(t *testing.T, data []byte) ([]Event, *Error) {
	t.Helper()
	evs, err := Collect(data)
	if err == nil {
		t.Fatalf("Collect(%x) expected error, got events %v", data, evs)
	}
	ce, ok := AsError(err)
	if !ok {
		t.Fatalf("Collect(%x) error is not *cbor.Error: %T %v", data, err, err)
	}
	return evs, ce
}

// sameEvents compares two event streams ignoring nothing: offsets, raw bits
// and content bytes must all match.
func sameEvents(t *testing.T, want, got []Event) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("event count mismatch: want %d, got %d\nwant: %v\ngot:  %v", len(want), len(got), want, got)
	}
	for i := range want {
		w, g := want[i], got[i]
		if w.Kind != g.Kind || w.Offset != g.Offset || w.Uint != g.Uint || w.Tag != g.Tag ||
			w.Bits != g.Bits || w.Width != g.Width || w.Bool != g.Bool || w.Simple != g.Simple ||
			w.Length != g.Length || w.Indef != g.Indef || !bytes.Equal(w.Data, g.Data) {
			t.Fatalf("event %d mismatch:\nwant: %+v\n got: %+v", i, w, g)
		}
	}
}

func TestCoreIntegers(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		want Event
	}{
		{"zero", []byte{0x00}, Event{Kind: KindUint, Offset: 0, Uint: 0}},
		{"small23", []byte{0x17}, Event{Kind: KindUint, Offset: 0, Uint: 23}},
		{"uint24", []byte{0x18, 0x18}, Event{Kind: KindUint, Offset: 0, Uint: 24}},
		{"nonminimal42-ai24", []byte{0x18, 0x2a}, Event{Kind: KindUint, Offset: 0, Uint: 42}},
		{"nonminimal42-ai25", []byte{0x19, 0x00, 0x2a}, Event{Kind: KindUint, Offset: 0, Uint: 42}},
		{"nonminimal42-ai26", []byte{0x1a, 0x00, 0x00, 0x00, 0x2a}, Event{Kind: KindUint, Offset: 0, Uint: 42}},
		{"nonminimal42-ai27", []byte{0x1b, 0, 0, 0, 0, 0, 0, 0, 0x2a}, Event{Kind: KindUint, Offset: 0, Uint: 42}},
		{"uint255", []byte{0x18, 0xff}, Event{Kind: KindUint, Offset: 0, Uint: 255}},
		{"uint65535", []byte{0x19, 0xff, 0xff}, Event{Kind: KindUint, Offset: 0, Uint: 65535}},
		{"uint65536", []byte{0x1a, 0x00, 0x01, 0x00, 0x00}, Event{Kind: KindUint, Offset: 0, Uint: 65536}},
		{"uintMax64", []byte{0x1b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, Event{Kind: KindUint, Offset: 0, Uint: math.MaxUint64}},
		{"negMinus1", []byte{0x20}, Event{Kind: KindNegInt, Offset: 0, Uint: 0}},
		{"negMinus24", []byte{0x37}, Event{Kind: KindNegInt, Offset: 0, Uint: 23}},
		{"negMinus25", []byte{0x38, 0x18}, Event{Kind: KindNegInt, Offset: 0, Uint: 24}},
		{"negNonminimal", []byte{0x3b, 0, 0, 0, 0, 0, 0, 0, 0x2a}, Event{Kind: KindNegInt, Offset: 0, Uint: 42}},
		{"negMinus2p64", []byte{0x3b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, Event{Kind: KindNegInt, Offset: 0, Uint: math.MaxUint64}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mustCollect(t, tc.raw)
			if len(got) != 1 {
				t.Fatalf("want 1 event, got %d: %+v", len(got), got)
			}
			sameEvents(t, []Event{tc.want}, got)
			if tc.want.Kind == KindNegInt {
				v, ok := got[0].Int64()
				if tc.want.Uint == math.MaxUint64 {
					if ok {
						t.Fatalf("-2^64 must not fit int64, got %d ok=true", v)
					}
				} else {
					want := -1 - int64(tc.want.Uint)
					if !ok || v != want {
						t.Fatalf("Int64 = %d,%v want %d", v, ok, want)
					}
				}
			}
		})
	}
}

func TestCoreSimpleAndBool(t *testing.T) {
	cases := []struct {
		raw  []byte
		want Event
	}{
		{[]byte{0xe0}, Event{Kind: KindSimple, Offset: 0, Simple: 0}},
		{[]byte{0xf3}, Event{Kind: KindSimple, Offset: 0, Simple: 19}},
		{[]byte{0xf8, 0x00}, Event{Kind: KindSimple, Offset: 0, Simple: 0}},
		{[]byte{0xf8, 0x13}, Event{Kind: KindSimple, Offset: 0, Simple: 19}},
		{[]byte{0xf8, 0xff}, Event{Kind: KindSimple, Offset: 0, Simple: 255}},
		{[]byte{0xf4}, Event{Kind: KindBool, Offset: 0, Bool: false}},
		{[]byte{0xf5}, Event{Kind: KindBool, Offset: 0, Bool: true}},
		{[]byte{0xf6}, Event{Kind: KindNull, Offset: 0}},
		{[]byte{0xf7}, Event{Kind: KindUndefined, Offset: 0}},
		// Non-shortest encodings of the assigned simple values keep semantics.
		{[]byte{0xf8, 0x14}, Event{Kind: KindBool, Offset: 0, Bool: false}},
		{[]byte{0xf8, 0x15}, Event{Kind: KindBool, Offset: 0, Bool: true}},
		{[]byte{0xf8, 0x16}, Event{Kind: KindNull, Offset: 0}},
		{[]byte{0xf8, 0x17}, Event{Kind: KindUndefined, Offset: 0}},
	}
	for _, tc := range cases {
		got := mustCollect(t, tc.raw)
		sameEvents(t, []Event{tc.want}, got)
	}
}

func TestCoreFloatsRawBits(t *testing.T) {
	cases := []struct {
		name  string
		raw   []byte
		width uint8
		bits  uint64
		isNaN bool
	}{
		{"f16 zero", cborgen.New().Float16(0x0000).Output(), 16, 0x0000, false},
		{"f16 negzero", cborgen.New().Float16(0x8000).Output(), 16, 0x8000, false},
		{"f16 one", cborgen.New().Float16(0x3c00).Output(), 16, 0x3c00, false},
		{"f16 max", cborgen.New().Float16(0x7bff).Output(), 16, 0x7bff, false},
		{"f16 inf", cborgen.New().Float16(0x7c00).Output(), 16, 0x7c00, false},
		{"f16 neginf", cborgen.New().Float16(0xfc00).Output(), 16, 0xfc00, false},
		{"f16 qnan", cborgen.New().Float16(0x7e00).Output(), 16, 0x7e00, true},
		{"f16 nanpayload", cborgen.New().Float16(0xfdff).Output(), 16, 0xfdff, true},
		{"f16 subnormal", cborgen.New().Float16(0x0001).Output(), 16, 0x0001, false},
		{"f32 one", cborgen.New().Float32(0x3f800000).Output(), 32, 0x3f800000, false},
		{"f32 nanpayload", cborgen.New().Float32(0x7ff80001).Output(), 32, 0x7ff80001, true},
		{"f64 one", cborgen.New().Float64(0x3ff0000000000000).Output(), 64, 0x3ff0000000000000, false},
		{"f64 qnan payload1", cborgen.New().Float64(0x7ff8000000000001).Output(), 64, 0x7ff8000000000001, true},
		{"f64 snan-ish", cborgen.New().Float64(0x7ff0000000000001).Output(), 64, 0x7ff0000000000001, true},
		{"f64 negnan", cborgen.New().Float64(0xfff8000000000000).Output(), 64, 0xfff8000000000000, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mustCollect(t, tc.raw)
			if len(got) != 1 || got[0].Kind != KindFloat {
				t.Fatalf("want one float event, got %+v", got)
			}
			ev := got[0]
			if ev.Width != tc.width || ev.Bits != tc.bits {
				t.Fatalf("width/bits = %d/%#x want %d/%#x", ev.Width, ev.Bits, tc.width, tc.bits)
			}
			f := ev.Float64()
			if tc.isNaN {
				if !math.IsNaN(f) {
					t.Fatalf("Float64() = %v want NaN (raw bits %#x)", f, ev.Bits)
				}
			} else if math.IsNaN(f) {
				t.Fatalf("Float64() unexpectedly NaN for bits %#x", ev.Bits)
			}
		})
	}
	// Exact half->double values for a few known patterns.
	if f := mustCollect(t, cborgen.New().Float16(0x3c00).Output())[0].Float64(); f != 1.0 {
		t.Fatalf("f16 0x3c00 -> %v want 1", f)
	}
	if f := mustCollect(t, cborgen.New().Float16(0x8000).Output())[0].Float64(); math.Float64bits(f) != 0x8000000000000000 {
		t.Fatalf("f16 -0 -> %#x want -0 bits", math.Float64bits(f))
	}
	if f := mustCollect(t, cborgen.New().Float16(0x0001).Output())[0].Float64(); f != 5.960464477539063e-08 {
		t.Fatalf("f16 min subnormal -> %v", f)
	}
}

func TestStringsAndUTF8(t *testing.T) {
	// "中" U+4E2D = E4 B8 AD; "汉字" = E6 B1 89 E5 AD 97.
	hanzi := []byte{0xe6, 0xb1, 0x89, 0xe5, 0xad, 0x97}
	raw := cborgen.New().TextBytes(hanzi).Output()
	got := mustCollect(t, raw)
	want := []Event{{Kind: KindText, Offset: 0, Data: hanzi}}
	sameEvents(t, want, got)
	if string(got[0].Data) != "汉字" {
		t.Fatalf("text = %q", got[0].Data)
	}

	// Every possible split of the Chinese string across Feed boundaries must
	// decode identically (a Han character may straddle two blocks).
	for split := 1; split < len(raw); split++ {
		p := New()
		var evs []Event
		emit := func(ev Event) error {
			if ev.Data != nil {
				ev.Data = append([]byte(nil), ev.Data...)
			}
			evs = append(evs, ev)
			return nil
		}
		if err := p.Feed(raw[:split], emit); err != nil {
			t.Fatalf("split %d first half: %v", split, err)
		}
		if err := p.Feed(raw[split:], emit); err != nil {
			t.Fatalf("split %d second half: %v", split, err)
		}
		if err := p.End(); err != nil {
			t.Fatalf("split %d End: %v", split, err)
		}
		sameEvents(t, want, evs)
	}

	// 4-byte emoji.
	emoji := []byte("😀")
	rawEmoji := cborgen.New().Text(string(emoji)).Output()
	sameEvents(t, []Event{{Kind: KindText, Offset: 0, Data: emoji}}, mustCollect(t, rawEmoji))

	// Empty strings.
	sameEvents(t, []Event{{Kind: KindBytes, Offset: 0, Data: []byte{}}},
		mustCollect(t, []byte{0x40}))
	sameEvents(t, []Event{{Kind: KindText, Offset: 0, Data: []byte{}}},
		mustCollect(t, []byte{0x60}))
}

func TestContainersAndSequence(t *testing.T) {
	// [1,2,3]
	raw := cborgen.New().ArrayBegin(3).Uint(1).Uint(2).Uint(3).Output()
	want := []Event{
		{Kind: KindArrayBegin, Offset: 0, Length: 3},
		{Kind: KindUint, Offset: 1, Uint: 1},
		{Kind: KindUint, Offset: 2, Uint: 2},
		{Kind: KindUint, Offset: 3, Uint: 3},
		{Kind: KindArrayEnd, Offset: 0},
	}
	sameEvents(t, want, mustCollect(t, raw))

	// {"a": 1}
	raw = cborgen.New().MapBegin(1).Text("a").Uint(1).Output()
	want = []Event{
		{Kind: KindMapBegin, Offset: 0, Length: 1},
		{Kind: KindText, Offset: 1, Data: []byte("a")},
		{Kind: KindUint, Offset: 3, Uint: 1},
		{Kind: KindMapEnd, Offset: 0},
	}
	sameEvents(t, want, mustCollect(t, raw))

	// Indefinite array [1, 2] with the break at offset 4.
	raw = []byte{0x9f, 0x01, 0x02, 0xff}
	want = []Event{
		{Kind: KindArrayBegin, Offset: 0, Indef: true},
		{Kind: KindUint, Offset: 1, Uint: 1},
		{Kind: KindUint, Offset: 2, Uint: 2},
		{Kind: KindArrayEnd, Offset: 3},
	}
	sameEvents(t, want, mustCollect(t, raw))

	// Indefinite map {"a": 1}.
	raw = []byte{0xbf, 0x61, 0x61, 0x01, 0xff}
	want = []Event{
		{Kind: KindMapBegin, Offset: 0, Indef: true},
		{Kind: KindText, Offset: 1, Data: []byte("a")},
		{Kind: KindUint, Offset: 3, Uint: 1},
		{Kind: KindMapEnd, Offset: 4},
	}
	sameEvents(t, want, mustCollect(t, raw))

	// Indefinite byte string with two chunks.
	raw = cborgen.New().BytesIndef([]byte{0x01}, []byte{0x02}).Output()
	// 5f 41 01 41 02 ff
	want = []Event{
		{Kind: KindBytesBegin, Offset: 0, Indef: true},
		{Kind: KindBytes, Offset: 1, Data: []byte{0x01}},
		{Kind: KindBytes, Offset: 3, Data: []byte{0x02}},
		{Kind: KindBytesEnd, Offset: 5},
	}
	sameEvents(t, want, mustCollect(t, raw))

	// Indefinite text string with Chinese chunks.
	raw = cborgen.New().TextIndef("汉", "字").Output()
	// 7f 63 e6b189 63 e5ad97 ff -> heads at 0,1,5,9? compute below via semantics.
	got := mustCollect(t, raw)
	if len(got) != 4 {
		t.Fatalf("want 4 events, got %+v", got)
	}
	if got[0].Kind != KindTextBegin || got[0].Offset != 0 || !got[0].Indef {
		t.Fatalf("bad begin: %+v", got[0])
	}
	if got[1].Kind != KindText || string(got[1].Data) != "汉" {
		t.Fatalf("chunk1: %+v", got[1])
	}
	if got[2].Kind != KindText || string(got[2].Data) != "字" {
		t.Fatalf("chunk2: %+v", got[2])
	}
	if got[3].Kind != KindTextEnd {
		t.Fatalf("bad end: %+v", got[3])
	}

	// CBOR sequence: three top-level items concatenated.
	seq := []byte{0x01, 0x02, 0x03}
	got = mustCollect(t, seq)
	if len(got) != 3 {
		t.Fatalf("sequence events = %d: %+v", len(got), got)
	}
	if err := New().Feed(seq, func(Event) error { return nil }); err != nil {
		t.Fatal(err)
	}

	// Empty definite containers close immediately with begin then end.
	sameEvents(t, []Event{
		{Kind: KindArrayBegin, Offset: 0, Length: 0},
		{Kind: KindArrayEnd, Offset: 0},
	}, mustCollect(t, []byte{0x80}))
	sameEvents(t, []Event{
		{Kind: KindMapBegin, Offset: 0, Length: 0},
		{Kind: KindMapEnd, Offset: 0},
	}, mustCollect(t, []byte{0xa0}))
}

func TestTagsAndBignum(t *testing.T) {
	// tag 2 + byte string 01 02 -> positive bignum 258.
	raw := cborgen.New().Tag(2).Bytes([]byte{0x01, 0x02}).Output()
	got := mustCollect(t, raw)
	if len(got) != 2 || got[0].Kind != KindTag || got[0].Tag != 2 || got[0].Offset != 0 {
		t.Fatalf("tag event wrong: %+v", got)
	}
	if got[1].Kind != KindBytes || !reflect.DeepEqual(got[1].Data, []byte{1, 2}) {
		t.Fatalf("tagged bytes wrong: %+v", got[1])
	}
	v, err := Bignum(got[0].Tag, got[1].Data)
	if err != nil || v.String() != "258" {
		t.Fatalf("bignum = %v err=%v", v, err)
	}

	// Tag 3 + content 00 -> -1; content 01 -> -2.
	for _, tc := range []struct {
		content []byte
		want    string
	}{{[]byte{0x00}, "-1"}, {[]byte{0x01}, "-2"}, {[]byte{0xff}, "-256"}} {
		raw = cborgen.New().Tag(3).Bytes(tc.content).Output()
		got = mustCollect(t, raw)
		v, err = Bignum(3, got[1].Data)
		if err != nil || v.String() != tc.want {
			t.Fatalf("tag3 content %x -> %v,%v want %s", tc.content, v, err, tc.want)
		}
	}

	// A >64-bit bignum preserves all bytes.
	bigBytes := make([]byte, 16)
	bigBytes[0] = 0x01
	bigBytes[15] = 0x01
	raw = cborgen.New().Tag(2).Bytes(bigBytes).Output()
	got = mustCollect(t, raw)
	v, err = Bignum(2, got[1].Data)
	if err != nil {
		t.Fatal(err)
	}
	wantBig := new(big.Int).Lsh(big.NewInt(1), 120)
	wantBig.Add(wantBig, big.NewInt(1)) // 2^120 + 1
	if v.Cmp(wantBig) != 0 || v.BitLen() != 121 {
		t.Fatalf("121-bit bignum = %s bitlen=%d want %s", v, v.BitLen(), wantBig)
	}

	// Non-shortest tag number accepted.
	raw = cborgen.New().TagForm(42, 8).Uint(7).Output()
	got = mustCollect(t, raw)
	if got[0].Kind != KindTag || got[0].Tag != 42 {
		t.Fatalf("nonminimal tag: %+v", got[0])
	}
}

func TestNestedStructureAndOffsets(t *testing.T) {
	// A realistic nested shape: {"tokens": [1,2,3], "nested": {"a": [{}]}}
	e := cborgen.New()
	e.MapBegin(2)
	e.Text("tokens")
	e.ArrayBegin(3).Uint(10).Uint(20).Uint(30)
	e.Text("nested")
	e.MapBegin(1)
	e.Text("a")
	e.ArrayBegin(1).MapBegin(0)
	raw := e.Output()
	evs := mustCollect(t, raw)
	// Structural kinds in order.
	wantKinds := []Kind{
		KindMapBegin, KindText, KindArrayBegin, KindUint, KindUint, KindUint, KindArrayEnd,
		KindText, KindMapBegin, KindText, KindArrayBegin, KindMapBegin, KindMapEnd, KindArrayEnd, KindMapEnd, KindMapEnd,
	}
	if len(evs) != len(wantKinds) {
		t.Fatalf("got %d events (%v), want %d kinds", len(evs), kindsOf(evs), len(wantKinds))
	}
	for i, k := range wantKinds {
		if evs[i].Kind != k {
			t.Fatalf("event %d kind = %s want %s (all: %v)", i, evs[i].Kind, k, kindsOf(evs))
		}
	}
}

func kindsOf(evs []Event) []Kind {
	out := make([]Kind, len(evs))
	for i, ev := range evs {
		out[i] = ev.Kind
	}
	return out
}

func TestBaseOffset(t *testing.T) {
	p := New(WithBaseOffset(1000))
	var got []Event
	err := p.Feed([]byte{0x01, 0x02}, func(ev Event) error {
		got = append(got, ev)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Offset != 1000 || got[1].Offset != 1001 {
		t.Fatalf("offsets = %d,%d want 1000,1001", got[0].Offset, got[1].Offset)
	}
	// Error offsets honor the base anchor as well.
	p2 := New(WithBaseOffset(50))
	err = p2.Feed([]byte{0xff}, func(Event) error { return nil })
	if ce2, ok := AsError(err); !ok || ce2.Offset != 50 {
		t.Fatalf("base offset error: err=%v", err)
	}
}
