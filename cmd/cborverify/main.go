// Command cborverify is the end-to-end acceptance harness for the cbor
// incremental CBOR decoder. It checks every requirement from the task
// specification — RFC 8949 coverage, segmentation independence, UTF-8
// handling, depth and memory bounds, error offsets, the throughput/latency
// gates, the 100M-element array memory/latency gate and thousand-connection
// slow-consumer isolation — and exits non-zero if any gate fails.
//
// Run:
//
//	go run ./cmd/cborverify           # full gates (includes 100M array)
//	go run ./cmd/cborverify -quick    # smaller volumes for a fast smoke run
package main

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"

	"cborstream"
	"cborstream/internal/cborgen"
)

type report struct {
	passes   int
	failures int
}

func (r *report) section(title string) {
	fmt.Printf("\n================================================================\n")
	fmt.Printf("  %s\n", title)
	fmt.Printf("================================================================\n")
}

func (r *report) check(name string, ok bool, detail string) {
	if ok {
		r.passes++
		fmt.Printf("  [PASS] %-46s %s\n", name, detail)
	} else {
		r.failures++
		fmt.Printf("  [FAIL] %-46s %s\n", name, detail)
	}
}

func main() {
	quick := false
	skipPerf := false
	for _, a := range os.Args[1:] {
		switch a {
		case "-quick":
			quick = true
		case "-skip-perf":
			skipPerf = true
		}
	}
	fmt.Println("cborverify: incremental CBOR decoder acceptance")
	fmt.Printf("go runtime / cores: %d\n", runtimeNumCPU())

	r := &report{}
	checkCorrectness(r)
	checkErrorPositions(r)
	checkUTF8Splits(r)
	checkMemoryBound(r)
	runPerfGates(r, quick, skipPerf)
	runHundredMillionGate(r, quick)
	runConcurrencyGate(r)

	fmt.Printf("\n================================================================\n")
	fmt.Printf("  RESULT: %d passed, %d failed\n", r.passes, r.failures)
	fmt.Printf("================================================================\n")
	if r.failures > 0 {
		os.Exit(1)
	}
}

// canonical renders an event stream into a comparable string (offsets, raw
// bits and content included) so chunking strategies can be compared exactly.
func canonical(evs []cbor.Event) string {
	var b strings.Builder
	for _, ev := range evs {
		fmt.Fprintf(&b, "%s@%d", ev.Kind, ev.Offset)
		switch ev.Kind {
		case cbor.KindUint, cbor.KindNegInt:
			fmt.Fprintf(&b, " u=%d", ev.Uint)
		case cbor.KindTag:
			fmt.Fprintf(&b, " tag=%d", ev.Tag)
		case cbor.KindFloat:
			fmt.Fprintf(&b, " w=%d bits=%#x", ev.Width, ev.Bits)
		case cbor.KindBool:
			fmt.Fprintf(&b, " v=%v", ev.Bool)
		case cbor.KindSimple:
			fmt.Fprintf(&b, " s=%d", ev.Simple)
		case cbor.KindArrayBegin, cbor.KindMapBegin, cbor.KindBytesBegin, cbor.KindTextBegin:
			fmt.Fprintf(&b, " len=%d indef=%v", ev.Length, ev.Indef)
		case cbor.KindBytes, cbor.KindText:
			fmt.Fprintf(&b, " data=%x", ev.Data)
		}
		b.WriteByte(';')
	}
	return b.String()
}

func collectChunks(data []byte, chunks [][]byte) ([]cbor.Event, error) {
	p := cbor.New()
	var evs []cbor.Event
	emit := func(ev cbor.Event) error {
		if ev.Data != nil {
			cp := make([]byte, len(ev.Data))
			copy(cp, ev.Data)
			ev.Data = cp
		}
		evs = append(evs, ev)
		return nil
	}
	for _, ch := range chunks {
		if err := p.Feed(ch, emit); err != nil {
			return evs, err
		}
	}
	if err := p.End(); err != nil {
		return evs, err
	}
	return evs, nil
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

func randomChunks(rng *rand.Rand, data []byte) [][]byte {
	var out [][]byte
	off := 0
	for off < len(data) {
		end := off + 1 + rng.Intn(512)
		if end > len(data) {
			end = len(data)
		}
		out = append(out, data[off:end])
		off = end
	}
	return out
}

func checkCorrectness(r *report) {
	r.section("1. RFC 8949 coverage and segmentation independence")

	// Hand vectors covering every major type and the information-preserving
	// edge cases.
	vectors := map[string][]byte{
		"uint-max64":      cborgen.New().Uint(^uint64(0)).Output(),
		"neg-minus-2p64":  cborgen.New().Neg(^uint64(0)).Output(),
		"nonminimal-uint": cborgen.New().UintForm(42, 8).Output(),
		"f16-1":           cborgen.New().Float16(0x3c00).Output(),
		"f16-nan-payload": cborgen.New().Float16(0xfdff).Output(),
		"f64-nan-payload": cborgen.New().Float64(0x7ff8000000000001).Output(),
		"simple-255":      cborgen.New().SimpleFull(255).Output(),
		"bignum-tag2":     cborgen.New().Tag(2).Bytes([]byte{0x01, 0x00, 0x00, 0x01}).Output(),
		"bignum-tag3":     cborgen.New().Tag(3).Bytes([]byte{0x00}).Output(),
		"nested":          mustNested(),
		"inference-shape": inferenceShape(),
		"cbor-sequence":   append(append([]byte{0x01, 0x02}, cborgen.New().Float64(1).Output()...), 0x03),
		"indef-all":       mustIndefAll(),
	}
	for name, data := range vectors {
		whole, err := cbor.Collect(data)
		if err != nil {
			r.check("vector/"+name, false, "whole decode error: "+err.Error())
			continue
		}
		want := canonical(whole)
		ok := true
		var detail string
		for _, size := range []int{1, 2, 3, 7, 64, 4096} {
			got, err := collectChunks(data, fixedChunks(data, size))
			if err != nil || canonical(got) != want {
				ok = false
				detail = fmt.Sprintf("fixed chunk %d mismatch err=%v", size, err)
				break
			}
		}
		rng := rand.New(rand.NewSource(int64(len(name)*7919 + len(data))))
		for trial := 0; trial < 20 && ok; trial++ {
			got, err := collectChunks(data, randomChunks(rng, data))
			if err != nil || canonical(got) != want {
				ok = false
				detail = fmt.Sprintf("random split trial %d mismatch err=%v", trial, err)
			}
		}
		r.check("segment-invariant/"+name, ok, firstNonEmpty(detail, fmt.Sprintf("%d events identical across chunkings", len(whole))))
	}

	// Random generated corpus.
	rng := rand.New(rand.NewSource(50167))
	bad := 0
	total := 0
	for seed := int64(1); seed <= 80; seed++ {
		r2 := rand.New(rand.NewSource(seed))
		e := cborgen.New()
		for i := 0; i < 1+r2.Intn(4); i++ {
			genRandom(r2, e, 0)
		}
		data := e.Output()
		total++
		want, err := cbor.Collect(data)
		if err != nil {
			bad++
			continue
		}
		got, err := collectChunks(data, fixedChunks(data, 1))
		if err != nil || canonical(got) != canonical(want) {
			bad++
			continue
		}
		got2, err := collectChunks(data, randomChunks(rng, data))
		if err != nil || canonical(got2) != canonical(want) {
			bad++
		}
	}
	r.check("random-corpus-chunk-invariance", bad == 0, fmt.Sprintf("%d streams, %d mismatches", total, bad))

	// Information preservation spot checks.
	evs, _ := cbor.Collect(cborgen.New().Float64(0x7ff8000000000001).Output())
	fev := evs[0]
	r.check("float-raw-bits-preserved", fev.Kind == cbor.KindFloat && fev.Width == 64 && fev.Bits == 0x7ff8000000000001,
		fmt.Sprintf("width=%d bits=%#x", fev.Width, fev.Bits))
	evs, _ = cbor.Collect(cborgen.New().Neg(^uint64(0)).Output())
	_, fits := evs[0].Int64()
	r.check("neg-2p64-not-truncated", evs[0].Kind == cbor.KindNegInt && evs[0].Uint == ^uint64(0) && !fits,
		fmt.Sprintf("magnitude=%#x int64-fits=%v", evs[0].Uint, fits))
}

func checkErrorPositions(r *report) {
	r.section("2. Errors carry the offending item's first-byte offset")
	cases := []struct {
		name string
		raw  []byte
		kind cbor.ErrorKind
		off  int64
	}{
		{"reserved-fc", []byte{0xfc}, cbor.KindReservedEncoding, 0},
		{"reserved-1f", []byte{0x1f}, cbor.KindReservedEncoding, 0},
		{"reserved-df-tag", []byte{0xdf}, cbor.KindReservedEncoding, 0},
		{"reserved-after-item", []byte{0x01, 0xfd, 0, 0}, cbor.KindReservedEncoding, 1},
		{"break-top", []byte{0xff}, cbor.KindBadBreak, 0},
		{"break-in-def-array", []byte{0x81, 0xff}, cbor.KindBadBreak, 1},
		{"break-in-def-map", []byte{0xa1, 0x01, 0xff}, cbor.KindBadBreak, 2},
		{"indef-bytes-with-uint", []byte{0x5f, 0x01, 0xff}, cbor.KindIndefChunkType, 1},
		{"indef-text-with-array", []byte{0x7f, 0x80, 0xff}, cbor.KindIndefChunkType, 1},
		{"indef-text-nested-indef", []byte{0x7f, 0x7f, 0x61, 0x61, 0xff, 0xff}, cbor.KindIndefChunkType, 1},
		{"invalid-utf8", []byte{0x61, 0xff}, cbor.KindInvalidUTF8, 0},
		{"invalid-utf8-second-item", cborgen.New().Text("ok").TextBytes([]byte{0xff}).Output(), cbor.KindInvalidUTF8, 3},
		{"depth-513", depthStream(513, 0x81), cbor.KindDepthExceeded, 512},
		{"trunc-indef-array", []byte{0x9f, 0x01}, cbor.KindTruncated, 0},
		{"trunc-def-array", []byte{0x83, 0x01, 0x02}, cbor.KindTruncated, 0},
		{"trunc-nested-outer", []byte{0x9f, 0x9f, 0x01}, cbor.KindTruncated, 0},
		{"trunc-huge-bytes", append(append([]byte{0x5b}, 0x10, 0, 0, 0, 0, 0, 0, 0), 'a', 'b'), cbor.KindTruncated, 0},
		{"trunc-partial-f16-head", []byte{0xf9, 0x3c}, cbor.KindTruncated, 0},
	}
	bad := 0
	for _, tc := range cases {
		p := cbor.New()
		var err error
		for _, ch := range fixedChunks(tc.raw, 1) {
			if e := p.Feed(ch, func(cbor.Event) error { return nil }); e != nil {
				err = e
				break
			}
		}
		if err == nil {
			err = p.End()
		}
		ce, ok := cbor.AsError(err)
		if !ok || ce.Kind != tc.kind || ce.Offset != tc.off {
			bad++
			fmt.Printf("    - %-28s got %v want %s@%d\n", tc.name, err, tc.kind, tc.off)
			continue
		}
		// errors.Is against the sentinel must work.
		if !errIsSentinel(err, tc.kind) {
			bad++
			fmt.Printf("    - %-28s errors.Is sentinel failed\n", tc.name)
		}
	}
	r.check("error-offset-table", bad == 0, fmt.Sprintf("%d cases, %d wrong", len(cases), bad))

	// One connection's error must not affect other parsers.
	pBad := cbor.New()
	err := pBad.Feed([]byte{0x9f, 0x01, 0xff, 0xfc}, func(cbor.Event) error { return nil })
	_, ok := cbor.AsError(err)
	othersOK := true
	shape := inferenceShape()
	for i := 0; i < 50; i++ {
		evs, e := collectChunks(shape, fixedChunks(shape, 1+(i%11)))
		if e != nil || len(evs) == 0 {
			othersOK = false
			break
		}
	}
	r.check("error-isolation-between-connections", ok && othersOK, "failed parser terminal; 50 sibling parsers decode")
}

func checkUTF8Splits(r *report) {
	r.section("3. UTF-8 across block boundaries")
	hanzi := []byte{0xe6, 0xb1, 0x89, 0xe5, 0xad, 0x97} // 汉字
	raw := cborgen.New().TextBytes(hanzi).Output()
	want, _ := cbor.Collect(raw)
	bad := 0
	for split := 1; split < len(raw); split++ {
		got, err := collectChunks(raw, [][]byte{raw[:split], raw[split:]})
		if err != nil || canonical(got) != canonical(want) {
			bad++
		}
	}
	r.check("hanzi-split-at-every-boundary", bad == 0, fmt.Sprintf("%d splits all decoded as 汉字", len(raw)-1))

	// Every chunk of an indefinite text string must itself be valid UTF-8;
	// a bad chunk is reported at that chunk's head.
	badChunk := []byte{0x7f, 0x62, 0xe4, 0xb8, 0xff}
	p := cbor.New()
	err := p.Feed(badChunk, func(cbor.Event) error { return nil })
	ce, _ := cbor.AsError(err)
	r.check("indef-text-bad-chunk-rejected", ce != nil && ce.Kind == cbor.KindInvalidUTF8 && ce.Offset == 1,
		fmt.Sprintf("err=%v", err))
}

func checkMemoryBound(r *report) {
	r.section("4. Memory bound for huge declared lengths")
	// Header declares 2^60 bytes; only a few bytes arrive, one byte per Feed.
	raw := append([]byte{0x5b},
		0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00) // 2^60
	raw = append(raw, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h')
	p := cbor.New()
	violations := 0
	for i := 0; i < len(raw); i++ {
		if err := p.Feed(raw[i:i+1], func(cbor.Event) error { return nil }); err != nil {
			// Truncation is expected only at End; Feed itself must not error.
			violations++
			break
		}
		received := p.StreamOffset()
		if cap := p.ResidentBytes(); int64(cap) > received*12/10+96<<10 {
			violations++
			fmt.Printf("    memory bound violated after %d bytes: resident=%d\n", received, cap)
			break
		}
	}
	endErr := p.End()
	ce, _ := cbor.AsError(endErr)
	r.check("bignum-length-no-overallocation", violations == 0 && ce != nil && ce.Kind == cbor.KindTruncated && ce.Offset == 0,
		fmt.Sprintf("max resident=%d B; End=%v", p.ResidentBytes(), endErr))

	// A larger received prefix (256 KiB) in 4 KiB blocks stays within the
	// 1.2x + 96 KiB envelope.
	const content = 256 << 10
	big := cborgen.New().Bytes(make([]byte, content)).Output() // valid full string
	p2 := cbor.New()
	v2 := 0
	for _, ch := range fixedChunks(big, 4<<10) {
		if err := p2.Feed(ch, func(cbor.Event) error { return nil }); err != nil {
			v2++
			break
		}
		if cap := p2.ResidentBytes(); int64(cap) > p2.StreamOffset()*12/10+96<<10 {
			v2++
			break
		}
	}
	if err := p2.End(); err != nil {
		v2++
	}
	r.check("large-string-growth-envelope", v2 == 0,
		fmt.Sprintf("256KiB string, peak decoder resident=%d B", p2.ResidentBytes()))
}

func errIsSentinel(err error, kind cbor.ErrorKind) bool {
	var target error
	switch kind {
	case cbor.KindReservedEncoding:
		target = cbor.ErrReservedEncoding
	case cbor.KindBadBreak:
		target = cbor.ErrBadBreak
	case cbor.KindIndefChunkType:
		target = cbor.ErrIndefChunkType
	case cbor.KindInvalidUTF8:
		target = cbor.ErrInvalidUTF8
	case cbor.KindDepthExceeded:
		target = cbor.ErrDepthExceeded
	case cbor.KindTruncated:
		target = cbor.ErrTruncated
	}
	return errors.Is(err, target)
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
