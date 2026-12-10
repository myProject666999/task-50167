package cbor

import "unicode/utf8"

// textValid reports whether data is legal UTF-8, as required for CBOR text
// strings (RFC 8949). Dictionary keys and token-ish strings are usually pure
// ASCII; that case is checked with an inline scan avoiding the per-call
// overhead of utf8.Valid on very short slices. Any byte with the high bit
// set is handed to the standards-compliant validator, which handles
// multi-byte sequences, surrogates and overlong encodings.
func textValid(data []byte) bool {
	for i := 0; i < len(data); i++ {
		if data[i]&0x80 != 0 {
			return utf8.Valid(data)
		}
	}
	return true
}
