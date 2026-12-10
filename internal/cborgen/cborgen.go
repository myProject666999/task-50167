// Package cborgen is a tiny, explicit CBOR encoder used by the package tests
// and the cborverify acceptance tool. It deliberately exposes every encoding
// choice (non-minimal integers, raw float bit patterns, indefinite forms) so
// the decoder's acceptance can target RFC 8949 edge cases. It is not part of
// the public API.
package cborgen

import (
	"encoding/binary"
	"math"
)

// Enc is a simple append-only CBOR byte builder.
type Enc struct {
	B []byte
}

// New returns an empty encoder.
func New() *Enc { return &Enc{} }

// Output returns the encoded bytes.
func (e *Enc) Output() []byte { return e.B }

// Reset clears the buffer.
func (e *Enc) Reset() { e.B = e.B[:0] }

// Raw appends raw bytes.
func (e *Enc) Raw(b ...byte) *Enc { e.B = append(e.B, b...); return e }

// Head appends a head byte for major type mt and additional info ai.
func (e *Enc) Head(mt, ai byte) *Enc { e.B = append(e.B, mt<<5|ai); return e }

// lengthHead appends the head encoding the unsigned length n for major type
// mt (0..6), using the shortest form unless forceForm selects a width
// (1 => 1-byte argument, 2 => 2, 4 => 4, 8 => 8).
func (e *Enc) lengthHead(mt byte, n uint64, forceForm int) *Enc {
	switch forceForm {
	case 1:
		e.Head(mt, 24)
		e.B = append(e.B, byte(n))
		return e
	case 2:
		e.Head(mt, 25)
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], uint16(n))
		e.B = append(e.B, b[:]...)
		return e
	case 4:
		e.Head(mt, 26)
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(n))
		e.B = append(e.B, b[:]...)
		return e
	case 8:
		e.Head(mt, 27)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], n)
		e.B = append(e.B, b[:]...)
		return e
	}
	switch {
	case n < 24:
		e.Head(mt, byte(n))
	case n <= 0xff:
		e.Head(mt, 24)
		e.B = append(e.B, byte(n))
	case n <= 0xffff:
		e.Head(mt, 25)
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], uint16(n))
		e.B = append(e.B, b[:]...)
	case n <= 0xffffffff:
		e.Head(mt, 26)
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(n))
		e.B = append(e.B, b[:]...)
	default:
		e.Head(mt, 27)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], n)
		e.B = append(e.B, b[:]...)
	}
	return e
}

// Uint encodes an unsigned integer (major type 0) using the shortest form.
func (e *Enc) Uint(n uint64) *Enc { return e.lengthHead(0, n, 0) }

// UintForm encodes an unsigned integer with an explicit argument width
// (see lengthHead); non-minimal encodings must decode to the same value.
func (e *Enc) UintForm(n uint64, form int) *Enc { return e.lengthHead(0, n, form) }

// Neg encodes a negative integer -1-n (major type 1) shortest.
func (e *Enc) Neg(n uint64) *Enc { return e.lengthHead(1, n, 0) }

// NegForm is UintForm for major type 1.
func (e *Enc) NegForm(n uint64, form int) *Enc { return e.lengthHead(1, n, form) }

// Bytes encodes a definite byte string (major type 2).
func (e *Enc) Bytes(b []byte) *Enc {
	e.lengthHead(2, uint64(len(b)), 0)
	e.B = append(e.B, b...)
	return e
}

// Text encodes a definite UTF-8 text string (major type 3).
func (e *Enc) Text(s string) *Enc {
	e.lengthHead(3, uint64(len(s)), 0)
	e.B = append(e.B, s...)
	return e
}

// TextBytes encodes a definite text string from raw UTF-8 bytes.
func (e *Enc) TextBytes(b []byte) *Enc {
	e.lengthHead(3, uint64(len(b)), 0)
	e.B = append(e.B, b...)
	return e
}

// ArrayBegin encodes a definite array head (major type 4) with n elements.
func (e *Enc) ArrayBegin(n uint64) *Enc { return e.lengthHead(4, n, 0) }

// ArrayBeginForm encodes an array head with an explicit width form.
func (e *Enc) ArrayBeginForm(n uint64, form int) *Enc { return e.lengthHead(4, n, form) }

// MapBegin encodes a definite map head (major type 5) with n pairs.
func (e *Enc) MapBegin(n uint64) *Enc { return e.lengthHead(5, n, 0) }

// Tag encodes a tag head (major type 6).
func (e *Enc) Tag(n uint64) *Enc { return e.lengthHead(6, n, 0) }

// TagForm encodes a tag head with an explicit width form.
func (e *Enc) TagForm(n uint64, form int) *Enc { return e.lengthHead(6, n, form) }

// ArrayIndefBegin writes 0x9f.
func (e *Enc) ArrayIndefBegin() *Enc { return e.Raw(0x9f) }

// MapIndefBegin writes 0xbf.
func (e *Enc) MapIndefBegin() *Enc { return e.Raw(0xbf) }

// BytesIndefBegin writes 0x5f.
func (e *Enc) BytesIndefBegin() *Enc { return e.Raw(0x5f) }

// TextIndefBegin writes 0x7f.
func (e *Enc) TextIndefBegin() *Enc { return e.Raw(0x7f) }

// Break writes the 0xff break stop code.
func (e *Enc) Break() *Enc { return e.Raw(0xff) }

// Bool encodes false (0xf4) or true (0xf5).
func (e *Enc) Bool(v bool) *Enc {
	if v {
		return e.Raw(0xf5)
	}
	return e.Raw(0xf4)
}

// Null writes 0xf6; Undefined writes 0xf7.
func (e *Enc) Null() *Enc      { return e.Raw(0xf6) }
func (e *Enc) Undefined() *Enc { return e.Raw(0xf7) }

// SimpleDirect writes a short-form simple value 0..23 (head 0xe0+v).
func (e *Enc) SimpleDirect(v byte) *Enc { return e.Raw(0xe0 | v&0x1f) }

// SimpleFull writes the two-byte simple encoding 0xf8 v.
func (e *Enc) SimpleFull(v byte) *Enc { return e.Raw(0xf8, v) }

// Float16 writes a float16 head (0xf9) with the given raw bits.
func (e *Enc) Float16(bits uint16) *Enc {
	e.Raw(0xf9)
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], bits)
	return e.Raw(b[:]...)
}

// Float32 writes a float32 head (0xfa) with the given raw bits.
func (e *Enc) Float32(bits uint32) *Enc {
	e.Raw(0xfa)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], bits)
	return e.Raw(b[:]...)
}

// Float64 writes a float64 head (0xfb) with the given raw bits.
func (e *Enc) Float64(bits uint64) *Enc {
	e.Raw(0xfb)
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], bits)
	return e.Raw(b[:]...)
}

// Float64Value encodes a float64 value via its bits.
func (e *Enc) Float64Value(f float64) *Enc { return e.Float64(math.Float64bits(f)) }

// BytesIndef encodes an indefinite byte string from definite chunks.
func (e *Enc) BytesIndef(chunks ...[]byte) *Enc {
	e.BytesIndefBegin()
	for _, c := range chunks {
		e.Bytes(c)
	}
	return e.Break()
}

// TextIndef encodes an indefinite text string from definite UTF-8 chunks.
func (e *Enc) TextIndef(chunks ...string) *Enc {
	e.TextIndefBegin()
	for _, c := range chunks {
		e.Text(c)
	}
	return e.Break()
}
