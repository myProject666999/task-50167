package main

import (
	"math/rand"
	"runtime"

	"cborstream/internal/cborgen"
)

func runtimeNumCPU() int { return runtime.NumCPU() }

// depthStream builds n nested definite one-child arrays followed by a zero.
func depthStream(n int, head byte) []byte {
	out := make([]byte, 0, n+1)
	for i := 0; i < n; i++ {
		out = append(out, head)
	}
	out = append(out, 0x00)
	return out
}

// mustNested is a fixed nested structure with maps, arrays and strings.
func mustNested() []byte {
	e := cborgen.New()
	e.MapBegin(2)
	e.Text("a")
	e.ArrayBegin(2).Uint(1).Text("x")
	e.Text("b")
	e.MapBegin(1).Text("k").Bool(true)
	return e.Output()
}

// mustIndefAll exercises every indefinite form plus tags and specials.
func mustIndefAll() []byte {
	e := cborgen.New()
	e.ArrayIndefBegin()
	e.MapIndefBegin()
	e.TextIndef("汉", "字")
	e.BytesIndef([]byte{1, 2}, []byte{3})
	e.Tag(7).SimpleFull(255)
	e.Float16(0x7e00)
	e.Break() // close map
	e.BytesIndef([]byte{0xaa})
	e.TextIndef("ok")
	e.Break() // close outer array
	return e.Output()
}

// inferenceShape mirrors the incident payload: token ids, log-prob floats
// (including special bit patterns), nested dictionaries and indefinite
// arrays/strings.
func inferenceShape() []byte {
	e := cborgen.New()
	e.MapBegin(4)
	e.Text("model")
	e.Text("gateway-cbor")
	e.Text("tokens")
	e.ArrayBegin(6)
	for _, id := range []uint64{101, 2048, 999999, 1 << 40, ^uint64(0), 0} {
		e.UintForm(id, int(id)%4)
	}
	e.Text("logprobs")
	e.ArrayBegin(6)
	for _, bits := range []uint64{
		0x3ff0000000000000, 0xbff0000000000000, 0x7ff8000000000001,
		0x4086800000000000, 0x0000000000000001, 0xfff0000000000000,
	} {
		e.Float64(bits)
	}
	e.Text("meta")
	e.MapBegin(3)
	e.Text("vocab")
	e.Uint(128000)
	e.Text("note")
	e.TextIndef("生成", "过程", "不定长")
	e.Text("weights")
	e.BytesIndef([]byte{0, 1}, []byte{0xff, 0xfe})
	e.Text("stream")
	e.ArrayIndefBegin()
	e.ArrayIndefBegin().Uint(1).Text("块").Break()
	e.MapIndefBegin().Text("k").Float16(0x3c00).Break()
	e.Break()
	return e.Output()
}

// genRandom emits one deterministic random CBOR value.
func genRandom(r *rand.Rand, e *cborgen.Enc, depth int) {
	if depth >= 5 {
		genLeaf(r, e)
		return
	}
	switch r.Intn(10) {
	case 0:
		e.UintForm(r.Uint64(), r.Intn(5))
	case 1:
		e.NegForm(r.Uint64(), r.Intn(5))
	case 2:
		b := make([]byte, r.Intn(48))
		_, _ = r.Read(b)
		e.Bytes(b)
	case 3:
		pool := []string{"", "a", "token", "汉字", "😀", "logprob", "词元", "x", "权重"}
		s := pool[r.Intn(len(pool))]
		for j := 0; j < r.Intn(4); j++ {
			s += pool[r.Intn(len(pool))]
		}
		e.Text(s)
	case 4:
		n := uint64(r.Intn(6))
		e.ArrayBeginForm(n, r.Intn(3))
		for i := 0; i < int(n); i++ {
			genRandom(r, e, depth+1)
		}
	case 5:
		e.ArrayIndefBegin()
		for i, n := 0, r.Intn(6); i < n; i++ {
			genRandom(r, e, depth+1)
		}
		e.Break()
	case 6:
		n := uint64(r.Intn(5))
		e.MapBegin(n)
		for i := 0; i < int(n); i++ {
			genRandom(r, e, depth+1)
			genRandom(r, e, depth+1)
		}
	case 7:
		e.MapIndefBegin()
		for i, n := 0, r.Intn(5); i < n; i++ {
			genRandom(r, e, depth+1)
			genRandom(r, e, depth+1)
		}
		e.Break()
	case 8:
		e.TagForm(r.Uint64()%1000, r.Intn(5))
		genRandom(r, e, depth+1)
	default:
		genLeaf(r, e)
	}
}

func genLeaf(r *rand.Rand, e *cborgen.Enc) {
	switch r.Intn(8) {
	case 0:
		e.Bool(r.Intn(2) == 0)
	case 1:
		e.Null()
	case 2:
		e.Undefined()
	case 3:
		e.SimpleDirect(byte(r.Intn(20)))
	case 4:
		e.SimpleFull(byte(r.Intn(256)))
	case 5:
		specials := []uint16{0x0000, 0x8000, 0x3c00, 0x7c00, 0xfc00, 0x7e00, 0xfdff, 0x0001}
		e.Float16(specials[r.Intn(len(specials))])
	case 6:
		if r.Intn(2) == 0 {
			e.Float64([]uint64{0x3ff0000000000000, 0x7ff8000000000001, 0x7ff0000000000001, 0xfff8000000000000, 0x0000000000000001}[r.Intn(5)])
		} else {
			e.Float32(uint32(r.Uint64()))
		}
	default:
		e.Uint(r.Uint64() % (1 << 40))
	}
}
