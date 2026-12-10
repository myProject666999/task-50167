package cbor

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"
)

// MaxDepth is the maximum permitted nesting depth of arrays, maps and
// indefinite-length strings. A container that would open at depth
// MaxDepth+1 is rejected with KindDepthExceeded before any of its events
// are emitted.
const MaxDepth = 512

// DefaultReadSize is the read chunk size used by NewDecoder.
const DefaultReadSize = 64 << 10

// Option configures a Parser at construction.
type Option func(*Config)

// Config holds Parser configuration.
type Config struct {
	// BaseOffset is the absolute stream offset of the first byte fed to
	// the Parser. It defaults to 0. Set it when resuming a logical
	// connection after reconnect so Error.Offset / Event.Offset remain
	// absolute in the connection byte stream.
	BaseOffset int64
}

// WithBaseOffset anchors all reported offsets at n for the first fed byte.
func WithBaseOffset(n int64) Option {
	return func(c *Config) { c.BaseOffset = n }
}

type frameKind uint8

const (
	frameArrayDef   frameKind = iota // definite-length array; remain = elements left
	frameArrayIndef                  // indefinite array; closed by break
	frameMapDef                      // definite map; remain = pairs left; keyPhase toggles
	frameMapIndef                    // indefinite map; keyPhase toggles
	frameBytesIndef                  // indefinite byte string; chunks are definite bytes
	frameTextIndef                   // indefinite text string; chunks are definite text
)

// frame is one open container/string on the parse stack. The stack depth is
// bounded by MaxDepth and its backing array is the only per-connection
// structure that grows with nesting (never with element count).
type frame struct {
	start    int64
	remain   uint64
	kind     frameKind
	keyPhase bool // maps only: false = next child is a key, true = it is a value
}

// Parser is a stateful, segmentation-independent CBOR event decoder for one
// connection. It performs no I/O, spawns no goroutines and shares no mutable
// state with other Parser instances; a gateway runs one Parser per
// connection from that connection's read loop.
//
// A Parser is not safe for concurrent use by multiple goroutines. After a
// protocol error Feed returns the same *Error forever; the connection
// stream is no longer trustworthy and the connection should be closed.
// Errors are fully confined to the Parser instance that saw them.
type Parser struct {
	cfg Config

	// stream is the number of bytes fed so far (excluding cfg.BaseOffset).
	stream int64

	// Current Feed input cursor. in aliases the caller's chunk for the
	// duration of Feed; pos is the next unconsumed byte.
	in  []byte
	pos int

	// Parked partial item head (at most 9 bytes: first byte + 8 argument
	// bytes). hb[0] is always the head's first byte.
	hb    [9]byte
	hHave int
	hSz   int
	hOff  int64

	// Accumulator for the content of a definite string/bytes item whose
	// content crosses Feed boundaries. It grows with bytes actually
	// received (never with the declared length) and is released after
	// the item is delivered.
	sb      []byte
	cActive bool
	cKind   Kind
	cOff    int64
	cLeft   uint64

	// stack of open containers/strings.
	stack []frame

	failed bool
	err    error

	emit EventFunc

	// events counts delivered events (diagnostics/tests).
	events uint64
}

// New creates a Parser with the given options.
func New(opts ...Option) *Parser {
	cfg := Config{}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return &Parser{cfg: cfg}
}

// Err returns the terminal error once Feed or End has failed.
func (p *Parser) Err() error { return p.err }

// EventCount returns the number of events delivered so far.
func (p *Parser) EventCount() uint64 { return p.events }

// Depth returns the number of currently open containers/strings.
func (p *Parser) Depth() int { return len(p.stack) }

// StreamOffset returns the number of bytes fed through Feed so far
// (excluding the configured BaseOffset).
func (p *Parser) StreamOffset() int64 { return p.stream }

// ResidentBytes reports the decoder-owned heap footprint in bytes that is
// proportional to buffered content or nesting — the stack backing array and
// the current string accumulator. It does not count the caller's input
// chunks. It is intended for the memory-bound acceptance checks.
func (p *Parser) ResidentBytes() int64 {
	return int64(cap(p.sb)) +
		int64(cap(p.stack))*int64(unsafe.Sizeof(frame{})) +
		9 // embedded head buffer
}

// Reset discards all partial state and the terminal error, returning the
// Parser to its initial configuration. It is useful when pooling parsers
// across connections; the common reconnect pattern instead builds a fresh
// Parser with WithBaseOffset.
func (p *Parser) Reset() {
	p.stream = 0
	p.in = nil
	p.pos = 0
	p.hb = [9]byte{}
	p.hHave = 0
	p.hSz = 0
	p.hOff = 0
	p.sb = nil
	p.cActive = false
	p.cKind = KindNone
	p.cOff = 0
	p.cLeft = 0
	p.stack = p.stack[:0]
	p.failed = false
	p.err = nil
	p.emit = nil
	p.events = 0
}

// Feed processes one arbitrary byte fragment. Every event whose bytes have
// arrived (including events completed by this fragment together with
// earlier fragments) is delivered synchronously through emit before Feed
// returns. The event sequence and offsets are independent of how the byte
// stream is split into fragments.
//
// A non-nil error from emit aborts processing and terminates the Parser;
// that error is returned unchanged.
func (p *Parser) Feed(chunk []byte, emit EventFunc) error {
	if p.failed {
		return p.err
	}
	if emit == nil {
		return errors.New("cbor: nil event callback")
	}
	p.emit = emit
	p.in = chunk
	p.pos = 0
	chunkBase := p.cfg.BaseOffset + p.stream
	p.stream += int64(len(chunk))

	// Resume a definite string/bytes content accumulation parked by an
	// earlier fragment.
	if p.cActive {
		if err := p.resumeContent(chunkBase); err != nil {
			return p.fail(err)
		}
	}
	// Resume a partial item head parked by an earlier fragment.
	if p.hHave > 0 {
		if err := p.resumeHead(); err != nil {
			return p.fail(err)
		}
	}
	if err := p.loop(chunkBase, emit); err != nil {
		return p.fail(err)
	}
	return nil
}

// End signals that no more bytes will arrive for this connection. It
// returns nil when the stream ends at a clean top-level item boundary
// (including after a complete CBOR sequence). If an item is still
// incomplete it returns *Error of KindTruncated whose Offset is the first
// byte of the outermost unfinished item. End puts the Parser in the
// terminal failed state.
func (p *Parser) End() error {
	if p.failed {
		return p.err
	}
	if p.cActive {
		return p.fail(p.protoError(KindTruncated, p.cOff,
			fmt.Sprintf("string/bytes content incomplete: %d byte(s) missing", p.cLeft), ErrTruncated))
	}
	if p.hHave > 0 {
		return p.fail(p.protoError(KindTruncated, p.hOff,
			"item header incomplete", ErrTruncated))
	}
	if len(p.stack) > 0 {
		outer := p.stack[0]
		return p.fail(p.protoError(KindTruncated, outer.start,
			fmt.Sprintf("outermost %s not closed (depth %d)", frameName(outer.kind), len(p.stack)),
			ErrTruncated))
	}
	return nil
}

func frameName(k frameKind) string {
	switch k {
	case frameArrayDef:
		return "definite array"
	case frameArrayIndef:
		return "indefinite array"
	case frameMapDef:
		return "definite map"
	case frameMapIndef:
		return "indefinite map"
	case frameBytesIndef:
		return "indefinite byte string"
	case frameTextIndef:
		return "indefinite text string"
	default:
		return "container"
	}
}

func (p *Parser) fail(err error) error {
	p.failed = true
	p.err = err
	return err
}

func (p *Parser) protoError(kind ErrorKind, off int64, detail string, sentinel error) *Error {
	return &Error{Kind: kind, Offset: off, Detail: detail, Err: sentinel}
}

func (p *Parser) proto(kind ErrorKind, off int64, detail string, sentinel error) error {
	return p.protoError(kind, off, detail, sentinel)
}

// loop is the hot inline parse loop over p.in[p.pos:]. When a complete head
// is available in the current fragment — the normal bulk path — scalar
// events are decoded and emitted flat here, crossing no extra dispatch
// frames. Heads split across fragments are parked and resumed through
// dispatch (cold path).
func (p *Parser) loop(chunkBase int64, emit EventFunc) error {
	for p.pos < len(p.in) {
		b := p.in[p.pos]
		off := chunkBase + int64(p.pos)

		// The break stop code is handled before the reserved-encoding
		// check because 0xff is major type 7 with additional info 31.
		if b == 0xff {
			p.pos++
			if err := p.handleBreak(off); err != nil {
				return err
			}
			continue
		}

		mt := b >> 5
		ai := b & 0x1f

		// Additional information 28/29/30 is reserved for every major
		// type; ai == 31 is the indefinite-length/break encoding handled
		// per major type below (and 0xff was handled above).
		if ai == 28 || ai == 29 || ai == 30 {
			return p.proto(KindReservedEncoding, off,
				fmt.Sprintf("additional information %d is reserved (head byte 0x%02x)", ai, b),
				ErrReservedEncoding)
		}
		if ai == 31 && (mt == 0 || mt == 1 || mt == 6) {
			return p.proto(KindReservedEncoding, off,
				fmt.Sprintf("indefinite-length encoding is not allowed for major type %d (head byte 0x%02x)", mt, b),
				ErrReservedEncoding)
		}

		// Inside an indefinite string, only a definite string chunk of the
		// same major type is legal. The break was handled above. Frame
		// kinds frameBytesIndef/frameTextIndef are the highest two.
		if len(p.stack) > 0 {
			top := &p.stack[len(p.stack)-1]
			if top.kind == frameBytesIndef && (mt != 2 || ai == 31) {
				return p.proto(KindIndefChunkType, off,
					fmt.Sprintf("indefinite byte string chunk must be a definite byte string, got major type %d ai %d (0x%02x)", mt, ai, b),
					ErrIndefChunkType)
			}
			if top.kind == frameTextIndef && (mt != 3 || ai == 31) {
				return p.proto(KindIndefChunkType, off,
					fmt.Sprintf("indefinite text string chunk must be a definite text string, got major type %d ai %d (0x%02x)", mt, ai, b),
					ErrIndefChunkType)
			}
		}

		hsz := headSize(ai)
		if p.pos+hsz > len(p.in) {
			p.parkHead(off, hsz)
			return nil
		}
		h := p.in[p.pos : p.pos+hsz]
		p.pos += hsz

		switch mt {
		case 0: // unsigned integer
			ev := Event{Kind: KindUint, Offset: off, Uint: headArg(ai, h)}
			p.events++
			if err := emit(ev); err != nil {
				return err
			}
			if st := p.tally(); st >= 0 {
				if err := p.closeTop(st, false); err != nil {
					return err
				}
			}

		case 1: // negative integer, value = -1 - argument
			ev := Event{Kind: KindNegInt, Offset: off, Uint: headArg(ai, h)}
			p.events++
			if err := emit(ev); err != nil {
				return err
			}
			if st := p.tally(); st >= 0 {
				if err := p.closeTop(st, false); err != nil {
					return err
				}
			}

		case 6: // tag: transparent wrapper, not a child itself
			p.events++
			if err := emit(Event{Kind: KindTag, Offset: off, Tag: headArg(ai, h)}); err != nil {
				return err
			}

		case 7: // simple values and floats — all are leaf items
			var ev Event
			switch {
			case ai < 24:
				switch ai {
				case 20:
					ev = Event{Kind: KindBool, Offset: off, Bool: false}
				case 21:
					ev = Event{Kind: KindBool, Offset: off, Bool: true}
				case 22:
					ev = Event{Kind: KindNull, Offset: off}
				case 23:
					ev = Event{Kind: KindUndefined, Offset: off}
				default:
					ev = Event{Kind: KindSimple, Offset: off, Simple: ai}
				}
			case ai == 24:
				sv := h[1]
				switch sv {
				case 20:
					ev = Event{Kind: KindBool, Offset: off, Bool: false}
				case 21:
					ev = Event{Kind: KindBool, Offset: off, Bool: true}
				case 22:
					ev = Event{Kind: KindNull, Offset: off}
				case 23:
					ev = Event{Kind: KindUndefined, Offset: off}
				default:
					ev = Event{Kind: KindSimple, Offset: off, Simple: sv}
				}
			case ai == 25:
				ev = Event{Kind: KindFloat, Offset: off, Width: 16, Bits: uint64(binary.BigEndian.Uint16(h[1:3]))}
			case ai == 26:
				ev = Event{Kind: KindFloat, Offset: off, Width: 32, Bits: uint64(binary.BigEndian.Uint32(h[1:5]))}
			default: // ai == 27
				ev = Event{Kind: KindFloat, Offset: off, Width: 64, Bits: binary.BigEndian.Uint64(h[1:9])}
			}
			p.events++
			if err := emit(ev); err != nil {
				return err
			}
			if st := p.tally(); st >= 0 {
				if err := p.closeTop(st, false); err != nil {
					return err
				}
			}

		case 2, 3: // byte string / text string
			if ai == 31 {
				if mt == 2 {
					if err := p.openString(KindBytesBegin, frameBytesIndef, off); err != nil {
						return err
					}
				} else if err := p.openString(KindTextBegin, frameTextIndef, off); err != nil {
					return err
				}
				break
			}
			length := headArg(ai, h)
			avail := uint64(len(p.in) - p.pos)
			if avail >= length {
				// Fast path: the whole content is inside this fragment;
				// deliver a zero-copy view and account it inline.
				data := p.in[p.pos : p.pos+int(length)]
				p.pos += int(length)
				if mt == 3 && !textValid(data) {
					return p.proto(KindInvalidUTF8, off,
						"text string content is not valid UTF-8", ErrInvalidUTF8)
				}
				kind := KindBytes
				if mt == 3 {
					kind = KindText
				}
				p.events++
				if err := emit(Event{Kind: kind, Offset: off, Data: data}); err != nil {
					return err
				}
				if st := p.tally(); st >= 0 {
					if err := p.closeTop(st, false); err != nil {
						return err
					}
				}
			} else if mt == 2 {
				if err := p.content(KindBytes, off, length); err != nil {
					return err
				}
			} else {
				if err := p.content(KindText, off, length); err != nil {
					return err
				}
			}

		case 4: // array
			if ai == 31 {
				if err := p.openContainer(KindArrayBegin, frameArrayIndef, off, 0, true); err != nil {
					return err
				}
			} else if err := p.openContainer(KindArrayBegin, frameArrayDef, off, headArg(ai, h), false); err != nil {
				return err
			}

		case 5: // map
			if ai == 31 {
				if err := p.openContainer(KindMapBegin, frameMapIndef, off, 0, true); err != nil {
					return err
				}
			} else if err := p.openContainer(KindMapBegin, frameMapDef, off, headArg(ai, h), false); err != nil {
				return err
			}
		}
	}
	return nil
}

// tally is the hot-path per-leaf container accounting. It is kept small
// enough to be inlined into the parse loop. It decrements the current
// definite array/ map count and returns the head offset of a definite
// container that has just reached its declared count (the caller closes it
// via closeTop); it returns -1 otherwise. Indefinite containers need no
// counting.
func (p *Parser) tally() int64 {
	if len(p.stack) == 0 {
		return -1
	}
	t := &p.stack[len(p.stack)-1]
	switch t.kind {
	case frameArrayDef:
		t.remain--
		if t.remain == 0 {
			return t.start
		}
	case frameMapDef:
		if !t.keyPhase {
			t.keyPhase = true // key seen; the next child is its value
			return -1
		}
		t.keyPhase = false
		t.remain--
		if t.remain == 0 {
			return t.start
		}
	}
	return -1
}

// accountScalar accounts one fully parsed leaf item against the nearest open
// container. Definite arrays count children; definite maps alternate key
// then value and count pairs. When a definite container reaches its count it
// is closed (its End event emitted) and the closure is accounted to its
// parent by closeTop. Indefinite containers need no counting.
func (p *Parser) accountScalar() error {
	if len(p.stack) == 0 {
		return nil
	}
	top := &p.stack[len(p.stack)-1]
	switch top.kind {
	case frameArrayDef:
		top.remain--
		if top.remain == 0 {
			return p.closeTop(top.start, false)
		}
	case frameMapDef:
		if top.keyPhase {
			// This child was the value of the current pair.
			top.keyPhase = false
			top.remain--
			if top.remain == 0 {
				return p.closeTop(top.start, false)
			}
		} else {
			// This child was the key; the next child is its value.
			top.keyPhase = true
		}
	}
	return nil
}

// headSize returns the total number of bytes of a head with the given
// additional-info value: the initial byte plus 0/1/2/4/8 argument bytes.
func headSize(ai byte) int {
	switch ai {
	case 24:
		return 2
	case 25:
		return 3
	case 26:
		return 5
	case 27:
		return 9
	default: // 0..23 and 31 (single byte; 31 reaches here only for non-break paths already filtered)
		return 1
	}
}

// headArg decodes the unsigned argument carried by a head. For ai 0..23 the
// argument is the low 5 bits; for ai 24..27 it is the big-endian payload.
func headArg(ai byte, head []byte) uint64 {
	switch ai {
	case 24:
		return uint64(head[1])
	case 25:
		return uint64(binary.BigEndian.Uint16(head[1:3]))
	case 26:
		return uint64(binary.BigEndian.Uint32(head[1:5]))
	case 27:
		return binary.BigEndian.Uint64(head[1:9])
	default:
		return uint64(ai)
	}
}

func (p *Parser) parkHead(off int64, hsz int) {
	avail := copy(p.hb[:], p.in[p.pos:])
	p.hHave = avail
	p.hSz = hsz
	p.hOff = off
	p.pos = len(p.in)
}

// resumeHead completes a parked head using the front of the current chunk
// and dispatches it. On return p.pos points just past the consumed head
// bytes in p.in.
func (p *Parser) resumeHead() error {
	need := p.hSz - p.hHave
	take := len(p.in)
	if take > need {
		take = need
	}
	copy(p.hb[p.hHave:], p.in[:take])
	p.hHave += take
	p.pos = take
	if p.hHave < p.hSz {
		return nil // head still incomplete; wait for the next fragment
	}

	head := p.hb[:p.hSz]
	b := head[0]
	mt := b >> 5
	ai := b & 0x1f
	off := p.hOff
	p.hHave = 0
	p.hSz = 0
	p.hOff = 0
	return p.dispatch(mt, ai, head, off)
}

// resumeContent appends the current chunk to a parked string accumulator
// until the declared content length is reached, then delivers the event.
func (p *Parser) resumeContent(chunkBase int64) error {
	_ = chunkBase
	take := uint64(len(p.in))
	if take > p.cLeft {
		take = p.cLeft
	}
	if take > 0 {
		p.sb = appendGrow(p.sb, p.in[:take])
		p.cLeft -= take
		p.pos = int(take)
	}
	if p.cLeft > 0 {
		// The whole fragment was consumed but content is still missing.
		p.pos = len(p.in)
		return nil
	}

	data := p.sb
	if p.cKind == KindText && !textValid(data) {
		return p.proto(KindInvalidUTF8, p.cOff,
			"text string content is not valid UTF-8", ErrInvalidUTF8)
	}
	ev := Event{Kind: p.cKind, Offset: p.cOff, Data: data}
	if err := p.emitEvent(ev); err != nil {
		return err
	}
	p.cActive = false
	p.cKind = KindNone
	p.cLeft = 0
	p.sb = nil // release the accumulator; Event.Data is only valid during emit
	return p.itemDone()
}

// dispatch decodes one complete head and either emits a leaf event, opens a
// container, or consumes string content (inline zero-copy or parked).
func (p *Parser) dispatch(mt, ai byte, head []byte, off int64) error {
	switch mt {
	case 0: // unsigned integer
		return p.leaf(Event{Kind: KindUint, Offset: off, Uint: headArg(ai, head)})

	case 1: // negative integer, value = -1 - argument
		return p.leaf(Event{Kind: KindNegInt, Offset: off, Uint: headArg(ai, head)})

	case 6: // tag
		return p.emitEvent(Event{Kind: KindTag, Offset: off, Tag: headArg(ai, head)})

	case 7: // simple values and floats
		return p.dispatchSimple(ai, head, off)

	case 2: // byte string
		if ai == 31 {
			return p.openString(KindBytesBegin, frameBytesIndef, off)
		}
		return p.content(KindBytes, off, headArg(ai, head))

	case 3: // text string
		if ai == 31 {
			return p.openString(KindTextBegin, frameTextIndef, off)
		}
		return p.content(KindText, off, headArg(ai, head))

	case 4: // array
		if ai == 31 {
			return p.openContainer(KindArrayBegin, frameArrayIndef, off, 0, true)
		}
		return p.openContainer(KindArrayBegin, frameArrayDef, off, headArg(ai, head), false)

	case 5: // map
		if ai == 31 {
			return p.openContainer(KindMapBegin, frameMapIndef, off, 0, true)
		}
		return p.openContainer(KindMapBegin, frameMapDef, off, headArg(ai, head), false)
	}
	return nil
}

func (p *Parser) dispatchSimple(ai byte, head []byte, off int64) error {
	switch {
	case ai < 24:
		// Direct one-byte simple encoding 0xe0..0xf7.
		switch ai {
		case 20:
			return p.leaf(Event{Kind: KindBool, Offset: off, Bool: false})
		case 21:
			return p.leaf(Event{Kind: KindBool, Offset: off, Bool: true})
		case 22:
			return p.leaf(Event{Kind: KindNull, Offset: off})
		case 23:
			return p.leaf(Event{Kind: KindUndefined, Offset: off})
		default: // 0..19 are unassigned simple values.
			return p.leaf(Event{Kind: KindSimple, Offset: off, Simple: ai})
		}

	case ai == 24:
		// 0xf8 followed by the raw simple value 0..255. Values 20..23
		// carry the same assigned semantics as the short forms.
		sv := head[1]
		switch sv {
		case 20:
			return p.leaf(Event{Kind: KindBool, Offset: off, Bool: false})
		case 21:
			return p.leaf(Event{Kind: KindBool, Offset: off, Bool: true})
		case 22:
			return p.leaf(Event{Kind: KindNull, Offset: off})
		case 23:
			return p.leaf(Event{Kind: KindUndefined, Offset: off})
		default:
			return p.leaf(Event{Kind: KindSimple, Offset: off, Simple: sv})
		}

	case ai == 25: // float16
		bits := uint64(binary.BigEndian.Uint16(head[1:3]))
		return p.leaf(Event{Kind: KindFloat, Offset: off, Width: 16, Bits: bits})

	case ai == 26: // float32
		bits := uint64(binary.BigEndian.Uint32(head[1:5]))
		return p.leaf(Event{Kind: KindFloat, Offset: off, Width: 32, Bits: bits})

	default: // ai == 27, float64
		bits := binary.BigEndian.Uint64(head[1:9])
		return p.leaf(Event{Kind: KindFloat, Offset: off, Width: 64, Bits: bits})
	}
}

// content delivers a definite-length string/bytes item. When all content is
// inside the current fragment it is delivered zero-copy as a view into the
// caller's chunk; otherwise the available prefix is accumulated and the
// item is completed by resumeContent on a later Feed.
func (p *Parser) content(kind Kind, off int64, length uint64) error {
	avail := uint64(len(p.in) - p.pos)
	if avail >= length {
		data := p.in[p.pos : p.pos+int(length)]
		p.pos += int(length)
		if kind == KindText && !textValid(data) {
			return p.proto(KindInvalidUTF8, off,
				"text string content is not valid UTF-8", ErrInvalidUTF8)
		}
		if err := p.emitEvent(Event{Kind: kind, Offset: off, Data: data}); err != nil {
			return err
		}
		return p.itemDone()
	}

	// Content crosses the fragment boundary. Never allocate for `length`;
	// grow only with bytes actually present.
	p.cActive = true
	p.cKind = kind
	p.cOff = off
	p.cLeft = length - avail
	p.sb = appendGrow(p.sb, p.in[p.pos:])
	p.pos = len(p.in)
	return nil
}

func (p *Parser) openContainer(evKind Kind, fk frameKind, off int64, length uint64, indef bool) error {
	if len(p.stack) >= MaxDepth {
		return p.proto(KindDepthExceeded, off,
			fmt.Sprintf("nesting depth %d would exceed the limit of %d", len(p.stack)+1, MaxDepth),
			ErrDepthExceeded)
	}
	if err := p.emitEvent(Event{Kind: evKind, Offset: off, Length: length, Indef: indef}); err != nil {
		return err
	}
	p.stack = append(p.stack, frame{kind: fk, start: off, remain: length})
	// A zero-length definite container is complete immediately: emit its
	// end and account it as one child of the enclosing container.
	if !indef && length == 0 {
		return p.closeTop(off, false)
	}
	return nil
}

func (p *Parser) openString(evKind Kind, fk frameKind, off int64) error {
	if len(p.stack) >= MaxDepth {
		return p.proto(KindDepthExceeded, off,
			fmt.Sprintf("nesting depth %d would exceed the limit of %d", len(p.stack)+1, MaxDepth),
			ErrDepthExceeded)
	}
	if err := p.emitEvent(Event{Kind: evKind, Offset: off, Indef: true}); err != nil {
		return err
	}
	p.stack = append(p.stack, frame{kind: fk, start: off})
	return nil
}

// handleBreak processes a 0xff byte at offset off.
func (p *Parser) handleBreak(off int64) error {
	if len(p.stack) == 0 {
		return p.proto(KindBadBreak, off, "break marker at top level with no open indefinite item", ErrBadBreak)
	}
	top := &p.stack[len(p.stack)-1]
	switch top.kind {
	case frameArrayDef, frameMapDef:
		return p.proto(KindBadBreak, off,
			fmt.Sprintf("break marker inside a definite-length %s", frameName(top.kind)), ErrBadBreak)
	default:
		return p.closeTop(off, true)
	}
}

// closeTop pops the top frame, emits the matching end event and accounts the
// closed item as one completed child of its parent. byBreak selects the end
// event offset (the break byte vs the container head for implicit closes).
func (p *Parser) closeTop(endOff int64, byBreak bool) error {
	f := p.stack[len(p.stack)-1]
	p.stack = p.stack[:len(p.stack)-1]

	var ek Kind
	switch f.kind {
	case frameArrayDef, frameArrayIndef:
		ek = KindArrayEnd
	case frameMapDef, frameMapIndef:
		ek = KindMapEnd
	case frameBytesIndef:
		ek = KindBytesEnd
	case frameTextIndef:
		ek = KindTextEnd
	}
	off := f.start
	if byBreak {
		off = endOff
	}
	if err := p.emitEvent(Event{Kind: ek, Offset: off}); err != nil {
		return err
	}
	return p.itemDone()
}

// itemDone accounts a completed non-scalar item (a string content event or a
// closed container) against the nearest open container. The counting rules
// live in accountScalar, which is also the hot-path entry point.
func (p *Parser) itemDone() error {
	return p.accountScalar()
}

func (p *Parser) emitEvent(ev Event) error {
	p.events++
	return p.emit(ev)
}

// leaf emits a scalar/leaf event and then accounts the completed item against
// the enclosing container.
func (p *Parser) leaf(ev Event) error {
	if err := p.emitEvent(ev); err != nil {
		return err
	}
	return p.itemDone()
}

// appendGrow appends add to b while growing with a conservative ~1.2x policy
// so the retained capacity never far exceeds the number of received bytes
// (the string memory bound). It never grows by a declared length.
func appendGrow(b []byte, add []byte) []byte {
	need := len(b) + len(add)
	if cap(b) >= need {
		return append(b, add...)
	}
	newCap := cap(b)
	if newCap < 64 {
		newCap = 64
	}
	for newCap < need {
		newCap += newCap/5 + 1 // ~1.2x growth; geometric, amortized copies
	}
	nb := make([]byte, 0, newCap)
	nb = append(nb, b...)
	nb = append(nb, add...)
	return nb
}
