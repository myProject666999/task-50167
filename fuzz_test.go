package cbor

import (
	"bytes"
	"testing"
)

// FuzzParserSegmentationInvariant asserts that for ANY byte input, decoding
// once as a whole and decoding one byte at a time yield the same outcome:
// same error class/offset, or the same event sequence. This is the core
// segmentation-independence guarantee, including malformed and truncated data.
func FuzzParserSegmentationInvariant(f *testing.F) {
	seeds := [][]byte{
		nil,
		{0x00},
		{0xff},
		{0x9f, 0x01, 0xff},
		{0x9f, 0x01},
		{0x5f, 0x41, 0x01, 0xff},
		{0x7f, 0x63, 0xe4, 0xb8, 0xad, 0xff},
		{0x66, 0xe6, 0xb1, 0x89, 0xe5, 0xad, 0x97},
		{0xfb, 0x7f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x01},
		{0x1b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		{0x5b, 0x10, 0, 0, 0, 0, 0, 0, 0, 'a'},
		{0xfc},
		{0x82, 0x01, 0xfc},
		{0xa1, 0x61, 0x61, 0x01},
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		wholeEvents, wholeErr := Collect(data)
		chunkEvents, chunkErr := collectOneByte(data)

		if (wholeErr == nil) != (chunkErr == nil) {
			t.Fatalf("error presence differs: whole=%v chunked=%v (len=%d)", wholeErr, chunkErr, len(data))
		}
		if wholeErr != nil {
			we, wok := AsError(wholeErr)
			ce, cok := AsError(chunkErr)
			if !wok || !cok {
				t.Fatalf("non-*Error errors: whole=%T %v chunk=%T %v", wholeErr, wholeErr, chunkErr, chunkErr)
			}
			if we.Kind != ce.Kind || we.Offset != ce.Offset {
				t.Fatalf("error mismatch: whole %s@%d (%v) vs chunk %s@%d (%v)",
					we.Kind, we.Offset, wholeErr, ce.Kind, ce.Offset, chunkErr)
			}
			return
		}
		if !eventsEqualForFuzz(wholeEvents, chunkEvents) {
			t.Fatalf("event mismatch for input %x\nwhole=%+v\nchunk =%+v", data, wholeEvents, chunkEvents)
		}
	})
}

func collectOneByte(data []byte) ([]Event, error) {
	p := New()
	var evs []Event
	emit := func(ev Event) error {
		if ev.Data != nil {
			ev.Data = bytes.Clone(ev.Data)
		}
		evs = append(evs, ev)
		return nil
	}
	for i := 0; i < len(data); i++ {
		if err := p.Feed(data[i:i+1], emit); err != nil {
			return evs, err
		}
	}
	if err := p.End(); err != nil {
		return evs, err
	}
	return evs, nil
}

func eventsEqualForFuzz(a, b []Event) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x.Kind != y.Kind || x.Offset != y.Offset || x.Uint != y.Uint || x.Tag != y.Tag ||
			x.Bits != y.Bits || x.Width != y.Width || x.Bool != y.Bool || x.Simple != y.Simple ||
			x.Length != y.Length || x.Indef != y.Indef || !bytes.Equal(x.Data, y.Data) {
			return false
		}
	}
	return true
}
