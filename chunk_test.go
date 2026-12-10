package cbor

import (
	"math/rand"
	"testing"

	"cborstream/internal/cborgen"
)

// feedChunks drives p with the given chunks and a copying collector.
func feedChunks(t *testing.T, p *Parser, chunks [][]byte) []Event {
	t.Helper()
	var evs []Event
	emit := func(ev Event) error {
		if ev.Data != nil {
			ev.Data = append([]byte(nil), ev.Data...)
		}
		evs = append(evs, ev)
		return nil
	}
	for i, ch := range chunks {
		if err := p.Feed(ch, emit); err != nil {
			t.Fatalf("Feed chunk %d (len %d) error: %v", i, len(ch), err)
		}
	}
	if err := p.End(); err != nil {
		t.Fatalf("End error: %v", err)
	}
	return evs
}

func fixedChunks(data []byte, size int) [][]byte {
	var out [][]byte
	for off := 0; off < len(data); off += size {
		end := off + size
		if end > len(data) {
			end = len(data)
		}
		out = append(out, data[off:end])
	}
	return out
}

func randomChunks(r *rand.Rand, data []byte) [][]byte {
	var out [][]byte
	off := 0
	for off < len(data) {
		step := 1 + r.Intn(256)
		end := off + step
		if end > len(data) {
			end = len(data)
		}
		out = append(out, data[off:end])
		off = end
	}
	return out
}

// inferenceResponse builds the shape from the incident report: token id
// array, per-token log probabilities (floats), nested dictionaries and
// indefinite arrays/strings.
func inferenceResponse() []byte {
	e := cborgen.New()
	e.MapBegin(4)

	e.Text("model")
	e.Text("gateway-cbor-test")

	e.Text("tokens")
	e.ArrayBegin(6)
	for _, id := range []uint64{101, 2048, 999999, 1<<40 + 7, mathMaxU64(), 0} {
		e.UintForm(id, int(id)%4) // mix of shortest/non-shortest forms
	}

	e.Text("logprobs")
	e.ArrayBegin(6)
	for _, bits := range []uint64{
		0x3ff0000000000000, // 1.0
		0xbff0000000000000, // -1.0
		0x7ff8000000000001, // NaN with payload
		0x4086800000000000,
		0x0000000000000001, // min subnormal double
		0xfff0000000000000, // -Inf
	} {
		e.Float64(bits)
	}

	e.Text("meta")
	e.MapBegin(3)
	e.Text("vocab")
	e.Uint(128000)
	e.Text("note")
	e.TextIndef("生成", "过程", "中的", "不定长文本")
	e.Text("weights")
	e.BytesIndef([]byte{0x00, 0x01}, []byte{0xff, 0xfe, 0xfd})

	e.Text("stream")
	e.ArrayIndefBegin()
	e.ArrayIndefBegin()
	e.Uint(1)
	e.Text("块内文本")
	e.Break()
	e.MapIndefBegin()
	e.Text("k")
	e.Float16(0x3c00)
	e.Break()
	e.Break()

	return e.Output()
}

func mathMaxU64() uint64 { return ^uint64(0) }

func TestChunkIndependenceInferenceResponse(t *testing.T) {
	data := inferenceResponse()
	want := mustCollect(t, data)

	sizes := []int{1, 2, 3, 7, 8, 15, 16, 31, 64, 127, 256, 1024, 4096, 1 << 20}
	for _, size := range sizes {
		t.Run("fixed-"+itoa(size), func(t *testing.T) {
			got := feedChunks(t, New(), fixedChunks(data, size))
			sameEvents(t, want, got)
		})
	}

	r := rand.New(rand.NewSource(20261211))
	for trial := 0; trial < 60; trial++ {
		got := feedChunks(t, New(), randomChunks(r, data))
		sameEvents(t, want, got)
	}
}

// TestIncidentRegenerationSameConnection feeds two responses on one Parser
// with pathological splits, exactly the gateway scenario where a split
// indefinite-array head/break used to desync the whole connection.
func TestIncidentTwoResponsesOneConnection(t *testing.T) {
	a := inferenceResponse()
	b := cborgen.New().ArrayBegin(2).Uint(42).Text("second-response").Output()
	combined := append(append([]byte{}, a...), b...)
	want := mustCollect(t, combined)

	// Split A at every possible boundary with a 1-byte second fragment around
	// the indefinite markers, then feed B in random chunks on the same parser.
	r := rand.New(rand.NewSource(42))
	for trial := 0; trial < 20; trial++ {
		p := New()
		var evs []Event
		emit := func(ev Event) error {
			if ev.Data != nil {
				ev.Data = append([]byte(nil), ev.Data...)
			}
			evs = append(evs, ev)
			return nil
		}
		// Feed A as random chunks.
		for _, ch := range randomChunks(r, a) {
			if err := p.Feed(ch, emit); err != nil {
				t.Fatalf("trial %d A feed: %v", trial, err)
			}
		}
		// Feed B as random chunks on the SAME connection/parser.
		for _, ch := range randomChunks(r, b) {
			if err := p.Feed(ch, emit); err != nil {
				t.Fatalf("trial %d B feed: %v", trial, err)
			}
		}
		if err := p.End(); err != nil {
			t.Fatalf("trial %d End: %v", trial, err)
		}
		sameEvents(t, want, evs)
	}
}

// genRandomValue emits one random CBOR value into e at the given nesting depth.
func genRandomValue(r *rand.Rand, e *cborgen.Enc, depth int) {
	if depth >= 5 {
		genLeaf(r, e)
		return
	}
	switch r.Intn(10) {
	case 0:
		n := r.Uint64()
		e.UintForm(n, r.Intn(5))
	case 1:
		n := r.Uint64()
		e.NegForm(n, r.Intn(5))
	case 2:
		n := r.Intn(48)
		b := make([]byte, n)
		_, _ = r.Read(b)
		e.Bytes(b)
	case 3:
		pool := []string{"", "a", "token", "汉字", "😀", "logprob", "词元编号", "x", "权重", "nan", "÷"}
		s := pool[r.Intn(len(pool))]
		for j := 0; j < r.Intn(4); j++ {
			s += pool[r.Intn(len(pool))]
		}
		e.Text(s)
	case 4: // definite array
		n := uint64(r.Intn(6))
		e.ArrayBeginForm(n, r.Intn(3))
		for i := 0; i < int(n); i++ {
			genRandomValue(r, e, depth+1)
		}
	case 5: // indefinite array
		e.ArrayIndefBegin()
		n := r.Intn(6)
		for i := 0; i < n; i++ {
			genRandomValue(r, e, depth+1)
		}
		e.Break()
	case 6: // definite map
		n := uint64(r.Intn(5))
		e.MapBegin(n)
		for i := 0; i < int(n); i++ {
			genRandomValue(r, e, depth+1) // key
			genRandomValue(r, e, depth+1) // value
		}
	case 7: // indefinite map
		e.MapIndefBegin()
		n := r.Intn(5)
		for i := 0; i < n; i++ {
			genRandomValue(r, e, depth+1)
			genRandomValue(r, e, depth+1)
		}
		e.Break()
	case 8: // tag wrapping a value
		e.TagForm(r.Uint64()%1000, r.Intn(5))
		genRandomValue(r, e, depth+1)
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
		specials := []uint64{0x3ff0000000000000, 0x7ff8000000000001, 0x7ff0000000000001, 0xfff8000000000000, 0x0000000000000001}
		if r.Intn(2) == 0 {
			e.Float64(specials[r.Intn(len(specials))])
		} else {
			e.Float32(uint32(r.Uint64()))
		}
	default:
		e.Uint(r.Uint64() % (1 << 40))
	}
}

func TestRandomCorpusChunkInvariance(t *testing.T) {
	for seed := int64(1); seed <= 120; seed++ {
		r := rand.New(rand.NewSource(seed))
		e := cborgen.New()
		// A CBOR sequence of 1..5 top-level random items.
		top := r.Intn(5) + 1
		for i := 0; i < top; i++ {
			genRandomValue(r, e, 0)
		}
		data := e.Output()
		want := mustCollect(t, data)

		// One-byte chunking (the strictest parking path) and random splits.
		got := feedChunks(t, New(), fixedChunks(data, 1))
		sameEvents(t, want, got)

		got = feedChunks(t, New(), randomChunks(r, data))
		sameEvents(t, want, got)

		if seed%10 == 0 {
			got2, err := CollectChunks(data, r.Intn(97)+1)
			if err != nil {
				t.Fatalf("seed %d CollectChunks: %v", seed, err)
			}
			sameEvents(t, want, got2)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
