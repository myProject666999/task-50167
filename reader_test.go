package cbor

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"cborstream/internal/cborgen"
)

func TestDecoderNextMatchesCollect(t *testing.T) {
	data := inferenceResponse()
	want, err := Collect(data)
	if err != nil {
		t.Fatal(err)
	}
	d := NewDecoder(bytes.NewReader(data))
	var got []Event
	for {
		ev, err := d.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got = append(got, ev)
	}
	sameEvents(t, want, got)
}

func TestDecoderTruncatedOffset(t *testing.T) {
	// Outer indefinite array with an unfinished nested definite array.
	data := []byte{0x9f, 0x82, 0x01, 0x02}
	d := NewDecoder(bytes.NewReader(data), WithBaseOffset(0))
	var n int
	for {
		_, err := d.Next()
		if errors.Is(err, io.EOF) {
			t.Fatal("expected truncation error, got clean EOF")
		}
		if err != nil {
			ce, ok := AsError(err)
			if !ok || ce.Kind != KindTruncated || ce.Offset != 0 {
				t.Fatalf("err=%v", err)
			}
			break
		}
		n++
	}
	if n == 0 {
		t.Fatal("expected events before truncation")
	}
	// After the terminal error the queue is drained then the error repeats.
	if _, err := d.Next(); err == nil || !errors.Is(err, ErrTruncated) {
		t.Fatalf("subsequent Next = %v want sticky truncation", err)
	}
}

// slowReader returns data on the first Read and io.EOF afterwards, but also
// supports a reader that returns data together with EOF.
type eofAfterReader struct {
	data []byte
	read bool
}

func (r *eofAfterReader) Read(p []byte) (int, error) {
	if r.read {
		return 0, io.EOF
	}
	r.read = true
	n := copy(p, r.data)
	if n < len(r.data) {
		return n, nil
	}
	return n, io.EOF
}

func TestDecoderDataAndEOFTogether(t *testing.T) {
	data := cborgen.New().ArrayBegin(2).Uint(1).Uint(2).Output()
	d := NewDecoder(&eofAfterReader{data: data})
	var kinds []Kind
	for {
		ev, err := d.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		kinds = append(kinds, ev.Kind)
	}
	want := []Kind{KindArrayBegin, KindUint, KindUint, KindArrayEnd}
	if len(kinds) != len(want) {
		t.Fatalf("kinds=%v want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("kinds=%v want %v", kinds, want)
		}
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

func TestDecoderReaderErrorPassthrough(t *testing.T) {
	sentinel := errors.New("connection reset by peer")
	d := NewDecoder(failingReader{err: sentinel})
	if _, err := d.Next(); !errors.Is(err, sentinel) {
		t.Fatalf("got %v want reader error", err)
	}
}

func TestDecoderOwnedData(t *testing.T) {
	// The pull API must hand out Data that survives reuse of the read buffer.
	data := cborgen.New().Text("hello-ownership").Output()
	d := &Decoder{p: New(), r: bytes.NewReader(data), rbuf: make([]byte, 4)}
	ev, err := d.Next()
	if err != nil {
		t.Fatal(err)
	}
	if string(ev.Data) != "hello-ownership" {
		t.Fatalf("data=%q", ev.Data)
	}
	// Force another read cycle and ensure the retained event is unchanged.
	if _, err := d.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("second Next err=%v want EOF", err)
	}
	if string(ev.Data) != "hello-ownership" {
		t.Fatalf("data mutated: %q", ev.Data)
	}
}
