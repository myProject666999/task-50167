package cbor

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"testing"

	"cborstream/internal/cborgen"
)

// float64ArrayStream builds a definite array of n float64 elements with the
// given repeating bit pattern: 1 head byte + 8 payload bytes per element.
func float64ArrayStream(n int, bits uint64) []byte {
	e := cborgen.New()
	e.ArrayBegin(uint64(n))
	var payload [8]byte
	binary.BigEndian.PutUint64(payload[:], bits)
	pat := append([]byte{0xfb}, payload[:]...)
	for i := 0; i < n; i++ {
		e.Raw(pat...)
	}
	return e.Output()
}

func float16ArrayStream(n int, h uint16) []byte {
	e := cborgen.New()
	e.ArrayBegin(uint64(n))
	pat := cborgen.New().Float16(h).Output() // 0xf9 + 2 bytes = 3
	for i := 0; i < n; i++ {
		e.Raw(pat...)
	}
	return e.Output()
}

// mapShortStringStream builds P map pairs with short string keys/values,
// the dense dictionary/short-string workload from the spec.
func mapShortStringStream(pairs int) []byte {
	e := cborgen.New()
	e.MapBegin(uint64(pairs))
	for i := 0; i < pairs; i++ {
		key := fmt.Sprintf("k%d", i%1000)
		val := fmt.Sprintf("v%d", (i*7)%1000)
		e.Text(key).Text(val)
	}
	return e.Output()
}

// BenchmarkFloatArrayF64 is the headline throughput gate: decoding a large
// float64 array on one core must exceed 400 MB/s of input bytes. Run with
// `go test -bench=. -cpu=1 -benchmem`.
func BenchmarkFloatArrayF64(b *testing.B) {
	stream := float64ArrayStream(2_000_000, 0x3ff0000000000000) // ~18 MB
	p := New()
	var n int64
	emit := func(Event) error { n++; return nil }
	b.SetBytes(int64(len(stream)))
	b.ReportMetric(float64(len(stream))/1e6, "MB-per-iter")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Feed(stream, emit); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "events/s")
}

func BenchmarkFloatArrayF16(b *testing.B) {
	stream := float16ArrayStream(4_000_000, 0x3c00) // ~12 MB
	p := New()
	var n int64
	emit := func(Event) error { n++; return nil }
	b.SetBytes(int64(len(stream)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Feed(stream, emit); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "events/s")
}

// BenchmarkMapShortStrings targets the >=180 MB/s dictionary/short-string gate.
func BenchmarkMapShortStrings(b *testing.B) {
	stream := mapShortStringStream(200_000)
	p := New()
	var n int64
	emit := func(Event) error { n++; return nil }
	b.SetBytes(int64(len(stream)))
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "events/s")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Feed(stream, emit); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

// BenchmarkOneByteChunks exercises the strictest segmentation path: every
// head is parked and resumed across Feed calls.
func BenchmarkOneByteChunks(b *testing.B) {
	stream := bytes.Repeat([]byte{0x18, 0x2a}, 100_000) // 200 KB of uint 42
	chunks := fixedChunks(stream, 1)
	p := New()
	var n int64
	emit := func(Event) error { n++; return nil }
	b.SetBytes(int64(len(stream)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, ch := range chunks {
			if err := p.Feed(ch, emit); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "events/s")
}

// BenchmarkCollect measures the one-shot owning collector (includes event
// slice growth and string copies).
func BenchmarkCollect(b *testing.B) {
	stream := float64ArrayStream(200_000, 0x400921fb54442d18)
	b.SetBytes(int64(len(stream)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		evs, err := Collect(stream)
		if err != nil {
			b.Fatal(err)
		}
		if len(evs) != 200_001 { // begin + 200k floats + end
			b.Fatalf("events=%d", len(evs))
		}
	}
}

// BenchmarkDecoderPull measures the io.Reader pull API with a 64 KiB buffer.
func BenchmarkDecoderPull(b *testing.B) {
	stream := bytes.Repeat([]byte{0x01}, 200_000) // CBOR sequence of uint 1
	b.SetBytes(int64(len(stream)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d := NewDecoder(bytes.NewReader(stream))
		for {
			_, err := d.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}
