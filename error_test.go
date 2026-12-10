package cbor

import (
	"errors"
	"strings"
	"testing"

	"cborstream/internal/cborgen"
)

func TestReservedEncodingsAndOffsets(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		kind ErrorKind
		off  int64
	}{
		{"fc reserved", []byte{0xfc}, KindReservedEncoding, 0},
		{"fd reserved", []byte{0xfd, 0x00, 0x00}, KindReservedEncoding, 0},
		{"fe reserved", []byte{0xfe, 0, 0, 0, 0}, KindReservedEncoding, 0},
		{"mt0 ai31", []byte{0x1f}, KindReservedEncoding, 0},
		{"mt1 ai31", []byte{0x3f}, KindReservedEncoding, 0},
		{"mt6 ai31 tag", []byte{0xdf}, KindReservedEncoding, 0},
		{"reserved after valid item", []byte{0x01, 0xfc}, KindReservedEncoding, 1},
		{"reserved deep", []byte{0x82, 0x01, 0xfc}, KindReservedEncoding, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ce := mustCollectErr(t, tc.raw)
			if ce.Kind != tc.kind || ce.Offset != tc.off {
				t.Fatalf("got kind=%s offset=%d; want kind=%s offset=%d (err=%v)",
					ce.Kind, ce.Offset, tc.kind, tc.off, ce)
			}
			if !errors.Is(ce, sentinelFor(tc.kind)) {
				t.Fatalf("errors.Is(%v, %v) false", ce, sentinelFor(tc.kind))
			}
		})
	}
}

func sentinelFor(k ErrorKind) error {
	switch k {
	case KindReservedEncoding:
		return ErrReservedEncoding
	case KindBadBreak:
		return ErrBadBreak
	case KindIndefChunkType:
		return ErrIndefChunkType
	case KindInvalidUTF8:
		return ErrInvalidUTF8
	case KindDepthExceeded:
		return ErrDepthExceeded
	case KindTruncated:
		return ErrTruncated
	}
	return nil
}

func TestBadBreakOffsets(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		off  int64
	}{
		{"top level break", []byte{0xff}, 0},
		{"break inside definite array", []byte{0x81, 0xff}, 1},
		{"break inside definite map", []byte{0xa1, 0x01, 0xff}, 2},
		{"break after complete sequence", []byte{0x01, 0xff}, 1},
		{"second break in closed indef array", []byte{0x9f, 0x01, 0xff, 0xff}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ce := mustCollectErr(t, tc.raw)
			if ce.Kind != KindBadBreak || ce.Offset != tc.off {
				t.Fatalf("got kind=%s offset=%d; want BadBreak offset=%d (err=%v)", ce.Kind, ce.Offset, tc.off, ce)
			}
		})
	}
}

func TestIndefStringWrongChunkType(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		off  int64
	}{
		{"bytes-indef contains uint", []byte{0x5f, 0x01, 0xff}, 1},
		{"text-indef contains uint", []byte{0x7f, 0x01, 0xff}, 1},
		{"bytes-indef contains array", []byte{0x5f, 0x80, 0xff}, 1},
		{"text-indef contains map", []byte{0x7f, 0xa0, 0xff}, 1},
		{"bytes-indef contains tag", []byte{0x5f, 0xc0, 0x01, 0x40, 0xff}, 1},
		{"text-indef nested indef text", []byte{0x7f, 0x7f, 0x61, 0x61, 0xff, 0xff}, 1},
		{"bytes-indef chunk is indef bytes", []byte{0x5f, 0x5f, 0xff, 0xff}, 1},
		{"wrong type after valid chunk", []byte{0x7f, 0x61, 0x61, 0x01, 0xff}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ce := mustCollectErr(t, tc.raw)
			if ce.Kind != KindIndefChunkType || ce.Offset != tc.off {
				t.Fatalf("got kind=%s offset=%d; want IndefChunkType offset=%d (err=%v)",
					ce.Kind, ce.Offset, tc.off, ce)
			}
		})
	}
	// But same-type definite chunks of either string kind are legal.
	mustCollect(t, []byte{0x5f, 0x41, 0x01, 0x42, 0x02, 0x03, 0xff})
	// 7f [61 61]="a" [61 62]="b" ff
	mustCollect(t, []byte{0x7f, 0x61, 0x61, 0x61, 0x62, 0xff})
	mustCollect(t, cborgen.New().TextIndef("汉", "字").Output())
}

func TestInvalidUTF8Errors(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		off  int64
	}{
		{"lone continuation", []byte{0x61, 0x80}, 0},
		{"0xff byte", []byte{0x61, 0xff}, 0},
		{"truncated 3-byte", []byte{0x62, 0xe4, 0xb8}, 0},
		{"overlong", []byte{0x62, 0xc0, 0x80}, 0},
		{"surrogate", []byte{0x63, 0xed, 0xa0, 0x80}, 0},
		{"invalid in second item", cborgen.New().Text("ok").TextBytes([]byte{0xff}).Output(), 3},
		{"invalid indef chunk", []byte{0x7f, 0x62, 0xe4, 0xb8, 0xff}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ce := mustCollectErr(t, tc.raw)
			if ce.Kind != KindInvalidUTF8 || ce.Offset != tc.off {
				t.Fatalf("got kind=%s offset=%d; want InvalidUTF8 offset=%d (err=%v)",
					ce.Kind, ce.Offset, tc.off, ce)
			}
			// The same error must appear regardless of chunking.
			for _, size := range []int{1, 2, 3} {
				p := New()
				var first error
				for _, ch := range fixedChunks(tc.raw, size) {
					if err := p.Feed(ch, func(Event) error { return nil }); err != nil {
						first = err
						break
					}
				}
				if first == nil {
					first = p.End()
				}
				ce2, ok := AsError(first)
				if !ok || ce2.Kind != KindInvalidUTF8 || ce2.Offset != tc.off {
					t.Fatalf("chunk size %d: err=%v (want InvalidUTF8@%d)", size, first, tc.off)
				}
			}
		})
	}
}

func TestDepthLimit(t *testing.T) {
	// 512 nested definite arrays each with one child: accepted.
	deep := make([]byte, 0, 512+1)
	for i := 0; i < 512; i++ {
		deep = append(deep, 0x81) // definite array length 1
	}
	deep = append(deep, 0x00)
	evs := mustCollect(t, deep)
	if len(evs) != 2*512+1 { // 512 begins + 1 uint + 512 ends
		t.Fatalf("depth 512: %d events", len(evs))
	}
	pDepth := New()
	if err := pDepth.Feed(deep, func(Event) error { return nil }); err != nil {
		t.Fatalf("depth 512 feed: %v", err)
	}
	if pDepth.Depth() != 0 {
		t.Fatalf("all definite arrays should auto-close, depth=%d", pDepth.Depth())
	}

	// 513 nested arrays: the 513th head is at offset 512 and must be rejected
	// with a reason, without panicking.
	tooDeep := make([]byte, 0, 513+1)
	for i := 0; i < 513; i++ {
		tooDeep = append(tooDeep, 0x81)
	}
	tooDeep = append(tooDeep, 0x00)
	_, ce := mustCollectErr(t, tooDeep)
	if ce.Kind != KindDepthExceeded || ce.Offset != 512 {
		t.Fatalf("depth error = %s@%d want Depth@512 (%v)", ce.Kind, ce.Offset, ce)
	}
	if !strings.Contains(ce.Detail, "512") {
		t.Fatalf("depth error detail should explain the limit: %q", ce.Detail)
	}

	// Indefinite nesting counts too, and is rejected at the 513th head.
	indefDeep := make([]byte, 0, 513)
	for i := 0; i < 513; i++ {
		indefDeep = append(indefDeep, 0x9f)
	}
	_, ce = mustCollectErr(t, indefDeep)
	if ce.Kind != KindDepthExceeded || ce.Offset != 512 {
		t.Fatalf("indef depth error = %s@%d", ce.Kind, ce.Offset)
	}
}

func TestTruncationOffsets(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		off  int64
	}{
		{"indef array open", []byte{0x9f, 0x01}, 0},
		{"def array missing elems", []byte{0x83, 0x01, 0x02}, 0},
		{"def map missing pairs", []byte{0xa2, 0x01}, 0},
		{"nested outer wins", []byte{0x9f, 0x9f, 0x01}, 0},
		{"nested def outer", []byte{0x82, 0x9f, 0x01}, 0},
		{"partial float16 head", []byte{0xf9, 0x3c}, 0},
		{"partial float64 head", []byte{0xfb, 0x3f, 0xf0}, 0},
		{"partial length head", []byte{0x1b, 0x00, 0x00}, 0},
		{"huge declared bytes length few bytes", append(append([]byte{0x5b}, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00), 'a', 'b', 'c', 'd'), 0},
		{"huge declared text length", append(append([]byte{0x7b}, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00), 0xe4, 0xb8), 0},
		{"mid string content split", []byte{0x65, 'h', 'e', 'l'}, 0},
		{"inside nested second level", []byte{0x9f, 0x82, 0x01}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := New()
			var feedErr error
			for _, ch := range fixedChunks(tc.raw, 1) {
				if err := p.Feed(ch, func(Event) error { return nil }); err != nil {
					feedErr = err
					break
				}
			}
			var endErr error
			if feedErr == nil {
				endErr = p.End()
			} else {
				endErr = feedErr
			}
			ce, ok := AsError(endErr)
			if !ok {
				t.Fatalf("expected *Error, got %v", endErr)
			}
			if ce.Kind != KindTruncated || ce.Offset != tc.off {
				t.Fatalf("got %s@%d want Truncated@%d (%v)", ce.Kind, ce.Offset, tc.off, endErr)
			}
			if !errors.Is(endErr, ErrTruncated) {
				t.Fatalf("errors.Is ErrTruncated false: %v", endErr)
			}
			// Parser is terminal and keeps reporting the same error.
			if err := p.Feed([]byte{0x00}, func(Event) error { return nil }); !errors.Is(err, ErrTruncated) {
				t.Fatalf("sticky error expected, got %v", err)
			}
		})
	}
}

func TestCleanEndAfterSequence(t *testing.T) {
	for _, raw := range [][]byte{
		{0x01},
		{0x9f, 0x01, 0xff},
		cborgen.New().ArrayBegin(3).Uint(1).Uint(2).Uint(3).Output(),
		cborgen.New().BytesIndef([]byte{1}).Output(),
		{0x01, 0x02, 0x9f, 0xff}, // sequence ending with a complete empty indef array
	} {
		p := New()
		if err := p.Feed(raw, func(Event) error { return nil }); err != nil {
			t.Fatalf("feed %x: %v", raw, err)
		}
		if err := p.End(); err != nil {
			t.Fatalf("End %x: %v", raw, err)
		}
	}
}

// TestErrorIsolationAcrossParsers verifies that one connection's failure
// never touches another Parser instance.
func TestErrorIsolationAcrossParsers(t *testing.T) {
	bad := []byte{0x9f, 0x01, 0xff, 0xfc} // valid indef array then reserved byte
	good := inferenceResponse()

	badP := New()
	var badEvents int
	err := badP.Feed(bad, func(Event) error { badEvents++; return nil })
	if err == nil {
		t.Fatal("expected error on bad stream")
	}
	if ce, _ := AsError(err); ce.Kind != KindReservedEncoding || ce.Offset != 3 {
		t.Fatalf("bad stream error: %v", err)
	}

	for i := 0; i < 200; i++ {
		p := New()
		evs := feedChunks(t, p, fixedChunks(good, 1+(i%7)))
		if len(evs) == 0 {
			t.Fatal("good parser produced no events")
		}
		if err := p.End(); err != nil {
			t.Fatalf("good parser %d: %v", i, err)
		}
	}
	// The failed parser stays dead; a fresh one works.
	if err := badP.Feed(good, func(Event) error { return nil }); err == nil {
		t.Fatal("terminal parser should keep failing")
	}
	p := New()
	if err := p.Feed(good, func(Event) error { return nil }); err != nil {
		t.Fatalf("fresh parser after sibling failure: %v", err)
	}
}

func TestCallbackErrorTerminates(t *testing.T) {
	want := errors.New("caller stopped")
	p := New()
	calls := 0
	err := p.Feed([]byte{0x01, 0x02, 0x03}, func(Event) error {
		calls++
		if calls == 2 {
			return want
		}
		return nil
	})
	if !errors.Is(err, want) {
		t.Fatalf("callback error not propagated: %v", err)
	}
	if p.Err() != want {
		t.Fatalf("parser.Err() = %v want callback error", p.Err())
	}
	if err := p.Feed([]byte{0x00}, func(Event) error { return nil }); !errors.Is(err, want) {
		t.Fatalf("parser not terminal after callback error: %v", err)
	}
}

func TestNilCallback(t *testing.T) {
	p := New()
	if err := p.Feed([]byte{0x01}, nil); err == nil {
		t.Fatal("nil callback should error")
	}
}
