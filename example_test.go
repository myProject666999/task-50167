package cbor_test

import (
	"fmt"
	"strings"

	"cborstream"
)

// ExampleParser_chunked shows the recommended gateway pattern: one Parser per
// connection, arbitrary byte fragments, synchronous events.
func ExampleParser_chunked() {
	// A tiny CBOR response: {"token": 42, "ok": true}
	stream := []byte{
		0xa2,                          // map(2)
		0x65, 't', 'o', 'k', 'e', 'n', // text("token")
		0x18, 0x2a, // uint(42), non-shortest encoding
		0x62, 'o', 'k', // text("ok")
		0xf5, // true
	}

	p := cbor.New()
	var out []string
	// Feed in awkward 3-byte blocks; the event stream is identical to a
	// one-shot decode.
	for off := 0; off < len(stream); off += 3 {
		end := off + 3
		if end > len(stream) {
			end = len(stream)
		}
		err := p.Feed(stream[off:end], func(ev cbor.Event) error {
			switch ev.Kind {
			case cbor.KindMapBegin:
				out = append(out, fmt.Sprintf("map(%d)", ev.Length))
			case cbor.KindMapEnd:
				out = append(out, "map-end")
			case cbor.KindText:
				out = append(out, fmt.Sprintf("text(%q)", ev.Data))
			case cbor.KindUint:
				out = append(out, fmt.Sprintf("uint(%d)", ev.Uint))
			case cbor.KindBool:
				out = append(out, fmt.Sprintf("bool(%v)", ev.Bool))
			}
			return nil
		})
		if err != nil {
			panic(err)
		}
	}
	if err := p.End(); err != nil {
		panic(err)
	}
	fmt.Println(strings.Join(out, " "))
	// Output: map(2) text("token") uint(42) text("ok") bool(true) map-end
}

// ExampleCollect shows the one-shot convenience API for tests and tooling.
func ExampleCollect() {
	data := []byte{0x9f, 0xf9, 0x3c, 0x00, 0xff} // indef array [float16(1.0)]
	evs, err := cbor.Collect(data)
	if err != nil {
		panic(err)
	}
	for _, ev := range evs {
		switch ev.Kind {
		case cbor.KindArrayBegin:
			fmt.Println("array begin (indefinite)")
		case cbor.KindFloat:
			fmt.Printf("float%d bits=%#x value=%v\n", ev.Width, ev.Bits, ev.Float64())
		case cbor.KindArrayEnd:
			fmt.Println("array end")
		}
	}
	// Output:
	// array begin (indefinite)
	// float16 bits=0x3c00 value=1
	// array end
}
