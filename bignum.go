package cbor

import (
	"errors"
	"math/big"
)

// Bignum tag numbers (RFC 8949 section 3.4.2).
const (
	// TagPositiveBignum marks a positive arbitrary-precision integer whose
	// content is a big-endian byte string (major type 2).
	TagPositiveBignum uint64 = 2
	// TagNegativeBignum marks a negative arbitrary-precision integer:
	// the value is -1 - n where n is the big-endian unsigned content.
	TagNegativeBignum uint64 = 3
)

// Bignum decodes a tag-2/tag-3 big integer from its byte-string content.
// It preserves the full precision of the wire bytes (no 64-bit truncation).
// tag must be TagPositiveBignum or TagNegativeBignum; content is the
// definite byte string carried as the tagged item.
func Bignum(tag uint64, content []byte) (*big.Int, error) {
	n := new(big.Int).SetBytes(content) // big-endian, unsigned
	switch tag {
	case TagPositiveBignum:
		return n, nil
	case TagNegativeBignum:
		// CBOR negative bignum value = -1 - n, where n is the unsigned
		// big-endian content magnitude (so content 0x00 means -1).
		m := new(big.Int).Add(n, big.NewInt(1))
		return m.Neg(m), nil
	default:
		return nil, errors.New("cbor: Bignum expects tag 2 (positive) or 3 (negative)")
	}
}

// MustBignum is Bignum that panics on an unsupported tag; intended for
// encoders/tests where the tag is known.
func MustBignum(tag uint64, content []byte) *big.Int {
	v, err := Bignum(tag, content)
	if err != nil {
		panic(err)
	}
	return v
}
