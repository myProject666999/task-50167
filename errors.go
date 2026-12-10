package cbor

import (
	"errors"
	"fmt"
)

// ErrorKind enumerates the precise failure classes reported by the decoder.
type ErrorKind uint8

const (
	// KindReservedEncoding means the stream uses a reserved/unused encoding:
	// additional information 28/29/30 (0xfc/0xfd/0xfe) for any major type,
	// or additional information 31 on major types 0/1/6 (e.g. 0x1f, 0x3f,
	// 0xdf), which only major types 2..5 (indefinite lengths) and major
	// type 7 (the break code) may use.
	KindReservedEncoding ErrorKind = 1 + iota

	// KindBadBreak means a 0xff break marker appeared where no
	// indefinite-length container/string is open (top level, or inside a
	// definite-length array/map/string).
	KindBadBreak

	// KindIndefChunkType means an indefinite-length byte/text string
	// contains a chunk that is not a definite-length string of the same
	// major type (for example a number, array, map, tag or nested
	// indefinite string).
	KindIndefChunkType

	// KindInvalidUTF8 means a text string (a definite text item or one
	// chunk of an indefinite text string) is not legal UTF-8.
	KindInvalidUTF8

	// KindDepthExceeded means nesting of arrays/maps/indefinite strings
	// exceeds MaxDepth (512 levels).
	KindDepthExceeded

	// KindTruncated means the byte stream ended (Parser.End / the io.Reader
	// adapter hit EOF) while the outermost data item was still incomplete.
	// Offset points at that outermost unfinished item's first byte.
	KindTruncated
)

// String returns a stable machine-readable name for the error kind.
func (k ErrorKind) String() string {
	switch k {
	case KindReservedEncoding:
		return "reserved-encoding"
	case KindBadBreak:
		return "bad-break"
	case KindIndefChunkType:
		return "indef-chunk-type"
	case KindInvalidUTF8:
		return "invalid-utf8"
	case KindDepthExceeded:
		return "depth-exceeded"
	case KindTruncated:
		return "truncated"
	default:
		return fmt.Sprintf("unknown-error-kind(%d)", uint8(k))
	}
}

// Sentinel errors. Use errors.Is to test a failure class and errors.As to
// obtain the *Error carrying the stream offset.
var (
	ErrReservedEncoding = errors.New("cbor: reserved or unused CBOR encoding")
	ErrBadBreak         = errors.New("cbor: break marker (0xff) outside an indefinite-length container")
	ErrIndefChunkType   = errors.New("cbor: chunk of an indefinite string must be a definite string of the same type")
	ErrInvalidUTF8      = errors.New("cbor: text string is not valid UTF-8")
	ErrDepthExceeded    = errors.New("cbor: nesting depth exceeds the limit of 512")
	ErrTruncated        = errors.New("cbor: CBOR stream ended before the outermost item was complete")
)

// Error is the structured error returned for every protocol violation and
// for premature end of stream. Offset is the absolute offset, from 0 and
// counting the first byte of the connection stream, of the first byte of
// the offending data item — or of the outermost unfinished item for
// KindTruncated.
type Error struct {
	// Kind is the precise error class.
	Kind ErrorKind

	// Offset is the offending item's first byte offset.
	Offset int64

	// Detail is a human-readable explanation of the specific occurrence.
	Detail string

	// Err is the wrapped sentinel (one of the Err* values).
	Err error
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e == nil {
		return "cbor: <nil>"
	}
	if e.Detail != "" {
		return fmt.Sprintf("cbor: %s at offset %d: %s (%v)", e.Kind, e.Offset, e.Detail, e.Err)
	}
	return fmt.Sprintf("cbor: %s at offset %d: %v", e.Kind, e.Offset, e.Err)
}

// Unwrap exposes the sentinel cause.
func (e *Error) Unwrap() error { return e.Err }

// Is lets errors.Is(err, cbor.ErrInvalidUTF8) match an *Error of that kind
// even if the wrapped sentinel is reached through formatting.
func (e *Error) Is(target error) bool {
	te, ok := target.(*Error)
	if !ok {
		return false
	}
	return te.Kind == e.Kind
}

// AsError returns the *Error contained in err, if any.
func AsError(err error) (*Error, bool) {
	var ce *Error
	if errors.As(err, &ce) {
		return ce, true
	}
	return nil, false
}
