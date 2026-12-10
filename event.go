// Package cbor implements a segmentation-independent, incremental decoder for
// CBOR (RFC 8949) event streams, including concatenated CBOR sequences
// (RFC 8742).
//
// A Parser is bound to one connection: it performs no I/O and spawns no
// goroutines. Feed accepts byte fragments of arbitrary length (1 byte to
// several MiB) and delivers decoded events synchronously through an
// EventFunc. Feeding the same bytes in any chunking — one byte at a time,
// fixed blocks or whole buffers — produces the identical event sequence with
// identical absolute offsets.
//
// Event model
//
//   - KindUint / KindNegInt:   major types 0/1, full 64-bit payload in
//     Event.Uint (negative value is -1-Uint, so the
//     extreme encoding 0x3b ff..ff denotes -2^64).
//   - KindBytes / KindText:    definite-length byte/text strings; Event.Data
//     is the complete content (borrowed during the
//     callback). Text content is validated as UTF-8.
//   - KindArrayBegin/End, KindMapBegin/End:
//     arrays and maps, definite (Event.Length is the
//     element/pair count) or indefinite
//     (Event.Indef == true).
//   - KindBytesBegin/End, KindTextBegin/End:
//     indefinite-length byte/text strings; each
//     definite chunk is additionally delivered as a
//     KindBytes/KindText event.
//   - KindTag:                 major type 6 tag number in Event.Tag; the
//     tagged item's events follow.
//   - KindBool / KindNull / KindUndefined / KindSimple:
//     major type 7 simple values. KindSimple carries
//     the raw simple value (0..255).
//   - KindFloat:               major type 7 floats; Event.Width is 16/32/64
//     and Event.Bits is the raw bit pattern
//     (zero-extended for 16/32), so half precision
//     and every NaN bit pattern are preserved.
//
// Multiple top-level items (a CBOR sequence) are decoded one after another;
// Parser.End returns nil at a clean boundary and a *Error of KindTruncated
// whose Offset is the first byte of the outermost unfinished item when the
// stream ends mid-item.
package cbor

import (
	"math"
)

// EventFunc receives one decoded event synchronously inside Parser.Feed.
// The Event.Data slice (KindBytes/KindText) is borrowed from the Parser's
// current input or accumulation buffer and is valid only for the duration of
// the call; copy it if it must be retained. Returning a non-nil error aborts
// the current Feed and terminates the Parser; the error is returned unchanged.
type EventFunc func(Event) error

// Kind identifies the kind of one decoded event.
type Kind uint8

const (
	// KindNone is the zero value and never emitted.
	KindNone Kind = iota

	// KindUint is an unsigned integer (major type 0); Event.Uint is the value.
	KindUint

	// KindNegInt is a negative integer (major type 1); the value is
	// -1-Event.Uint. Event.Uint may be math.MaxUint64, denoting -2^64.
	KindNegInt

	// KindBytes is one definite-length byte string (major type 2);
	// Event.Data holds its content.
	KindBytes

	// KindText is one definite-length text string (major type 3);
	// Event.Data is valid UTF-8.
	KindText

	// KindArrayBegin opens an array (major type 4). Event.Length is the
	// declared element count for definite arrays; Event.Indef is true for
	// indefinite arrays (0x9f ... 0xff).
	KindArrayBegin
	// KindArrayEnd closes an array. For indefinite arrays Event.Offset is
	// the break byte; for definite arrays it is the array head's offset.
	KindArrayEnd

	// KindMapBegin opens a map (major type 5). Event.Length is the declared
	// number of key/value pairs for definite maps; Event.Indef marks
	// indefinite maps (0xbf ... 0xff).
	KindMapBegin
	// KindMapEnd closes a map; offset rules match KindArrayEnd.
	KindMapEnd

	// KindTag is a tag head (major type 6); Event.Tag is the tag number.
	// The tagged data item's events follow immediately.
	KindTag

	// KindBool is a boolean simple value (false = 0xf4, true = 0xf5, and
	// the equivalent non-shortest 0xf8 0x14 / 0xf8 0x15 encodings).
	KindBool
	// KindNull is null (0xf6 or 0xf8 0x16).
	KindNull
	// KindUndefined is undefined (0xf7 or 0xf8 0x17).
	KindUndefined
	// KindSimple is any other simple value (major type 7, additional
	// information 0..19 encoded directly, or 24 with a 0..255 byte).
	// Event.Simple carries the raw value.
	KindSimple

	// KindFloat is a floating-point value (major type 7, ai 25/26/27).
	// Event.Width is 16, 32 or 64; Event.Bits is the raw IEEE-754 bit
	// pattern, zero-extended to uint64 for width 16/32.
	KindFloat

	// KindBytesBegin opens an indefinite-length byte string (0x5f).
	KindBytesBegin
	// KindBytesEnd closes an indefinite-length byte string (the 0xff break).
	KindBytesEnd
	// KindTextBegin opens an indefinite-length text string (0x7f).
	KindTextBegin
	// KindTextEnd closes an indefinite-length text string (the 0xff break).
	KindTextEnd
)

// String returns a stable, human-readable event name.
func (k Kind) String() string {
	switch k {
	case KindUint:
		return "uint"
	case KindNegInt:
		return "neg-int"
	case KindBytes:
		return "bytes"
	case KindText:
		return "text"
	case KindArrayBegin:
		return "array-begin"
	case KindArrayEnd:
		return "array-end"
	case KindMapBegin:
		return "map-begin"
	case KindMapEnd:
		return "map-end"
	case KindTag:
		return "tag"
	case KindBool:
		return "bool"
	case KindNull:
		return "null"
	case KindUndefined:
		return "undefined"
	case KindSimple:
		return "simple"
	case KindFloat:
		return "float"
	case KindBytesBegin:
		return "bytes-begin"
	case KindBytesEnd:
		return "bytes-end"
	case KindTextBegin:
		return "text-begin"
	case KindTextEnd:
		return "text-end"
	default:
		return "unknown-event"
	}
}

// Event is one decoded CBOR event. Every field except Kind and Offset is
// meaningful only for the kinds documented above.
type Event struct {
	// Kind is the event kind.
	Kind Kind

	// Offset is the absolute stream offset (counting from the configured
	// BaseOffset, default 0) of the first byte of the data item that
	// produced this event. For end events synthesized after a definite
	// container's declared count is exhausted, it is the container head's
	// offset; for break-closed ends it is the break byte's offset.
	Offset int64

	// Uint is the value of KindUint, or the encoded magnitude n of
	// KindNegInt whose value is -1-n.
	Uint uint64

	// Tag is the tag number for KindTag.
	Tag uint64

	// Bits is the raw floating-point bit pattern for KindFloat. For width
	// 16/32 it is zero-extended; inspect Width to interpret it.
	Bits uint64

	// Width is the floating-point width in bits: 16, 32 or 64.
	Width uint8

	// Bool is the boolean value for KindBool.
	Bool bool

	// Simple is the raw simple value for KindSimple (0..255).
	Simple uint8

	// Length is the declared count for container begin events: number of
	// array elements, number of map key/value pairs, or content length in
	// bytes for definite strings (the string's own event carries Data).
	Length uint64

	// Indef is true for indefinite-length container/string begin events.
	Indef bool

	// Data is the complete content of a KindBytes/KindText event.
	//
	// The slice is borrowed from the Parser's current input fragment or
	// its internal accumulation buffer and is valid only for the duration
	// of the EventFunc call. Copy it if it must outlive the callback.
	Data []byte
}

// Float64 returns the floating-point value of a KindFloat event. The raw
// bit pattern is always available in Event.Bits (including NaN payloads);
// this helper performs the exact half->double conversion for Width 16 and
// the standard float32->float64 widening for Width 32.
func (e Event) Float64() float64 {
	switch e.Width {
	case 16:
		return math.Float64frombits(HalfToFloat64Bits(uint16(e.Bits)))
	case 32:
		return float64(math.Float32frombits(uint32(e.Bits)))
	default:
		return math.Float64frombits(e.Bits)
	}
}

// Int64 returns the signed value of a KindNegInt event when it fits in
// int64. The encoding with magnitude math.MaxUint64 denotes -2^64 and
// reports ok == false; use Event.Uint (the magnitude) or Bignum for the
// exact value.
func (e Event) Int64() (value int64, ok bool) {
	if e.Kind != KindNegInt || e.Uint > math.MaxInt64 {
		return 0, false
	}
	return -1 - int64(e.Uint), true
}

// HalfToFloat64Bits converts an IEEE 754 binary16 bit pattern to the
// equivalent binary64 bit pattern exactly, including subnormals, signed
// zeros, infinities and NaN payloads (the half payload is shifted into the
// low mantissa bits of the double NaN).
func HalfToFloat64Bits(h uint16) uint64 {
	sign := uint64(h&0x8000) << 48 // bit 15 -> bit 63
	exp := uint64((h >> 10) & 0x1f)
	mant := uint64(h & 0x03ff)

	switch {
	case exp == 0:
		if mant == 0 {
			return sign // signed zero
		}
		// Half subnormal: value = mant * 2^-24. Normalize the 10-bit
		// mantissa into [1024,2048) and rebias the double exponent.
		m := mant
		shift := 0
		for m < 0x0400 {
			m <<= 1
			shift++
		}
		doubleExp := uint64(1009 - shift) // unbiased exponent is -24-shift
		return sign | (doubleExp << 52) | ((m - 0x0400) << 42)
	case exp == 31:
		// Infinity or NaN: widen the exponent and preserve the payload.
		return sign | (0x07ff << 52) | (mant << 42)
	default:
		// Normal half: bias 15 -> double bias 1023.
		return sign | ((exp + 1008) << 52) | (mant << 42)
	}
}
