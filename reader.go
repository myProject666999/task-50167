package cbor

import (
	"bytes"
	"io"
)

// Decoder is a convenience pull API built on Parser for services that use the
// classic "read from an io.Reader, take one event at a time" loop. Each
// returned Event owns its Data (a copy), so it is safe to retain.
//
// A Decoder is bound to one reader/connection and is driven from one
// goroutine. For maximum throughput with zero-copy delivery, use
// Parser.Feed directly with an EventFunc.
//
// Decoder drains events already queued before surfacing a terminal error, so
// a final read containing both events and EOF never loses data.
type Decoder struct {
	p    *Parser
	r    io.Reader
	rbuf []byte

	q           []Event
	terminal    error
	terminalSet bool
}

// NewDecoder wraps r. Options are forwarded to the underlying Parser (for
// example WithBaseOffset). The read buffer defaults to DefaultReadSize.
func NewDecoder(r io.Reader, opts ...Option) *Decoder {
	return &Decoder{
		p:    New(opts...),
		r:    r,
		rbuf: make([]byte, DefaultReadSize),
	}
}

// Parser exposes the underlying push parser (EventCount, Depth, End, ...).
func (d *Decoder) Parser() *Parser { return d.p }

// Next returns the next decoded event. It returns io.EOF when the reader
// ends cleanly at a top-level item boundary. If the reader ends while an
// item is incomplete, it returns a *Error of KindTruncated whose Offset is
// the outermost unfinished item's first byte. Non-EOF reader errors (for
// example a connection reset) are returned unchanged and become terminal.
func (d *Decoder) Next() (Event, error) {
	if len(d.q) > 0 {
		ev := d.q[0]
		d.q = d.q[1:]
		return ev, nil
	}
	if d.terminalSet {
		return Event{}, d.terminal
	}

	for {
		n, readErr := d.r.Read(d.rbuf)
		if n > 0 {
			if err := d.p.Feed(d.rbuf[:n], d.enqueue); err != nil {
				// The Parser is terminal; events earlier in this same
				// fragment were already enqueued and are drained first.
				d.setTerminal(err)
			}
		}

		if len(d.q) > 0 {
			ev := d.q[0]
			d.q = d.q[1:]
			return ev, nil
		}
		if d.terminalSet {
			return Event{}, d.terminal
		}

		if readErr != nil {
			if readErr == io.EOF {
				if err := d.p.End(); err != nil {
					d.setTerminal(err)
					return Event{}, err
				}
				d.setTerminal(io.EOF)
				return Event{}, io.EOF
			}
			d.setTerminal(readErr)
			return Event{}, readErr
		}
	}
}

func (d *Decoder) setTerminal(err error) {
	if !d.terminalSet {
		d.terminal = err
		d.terminalSet = true
	}
}

// enqueue is the Parser callback. String/bytes Data aliases the read buffer
// (which is reused by the next Read), so content is copied into the queue.
func (d *Decoder) enqueue(ev Event) error {
	if len(ev.Data) > 0 {
		cp := make([]byte, len(ev.Data))
		copy(cp, ev.Data)
		ev.Data = cp
	}
	d.q = append(d.q, ev)
	return nil
}

// Collect decodes a complete byte slice in one shot and returns every event.
// All Event.Data slices are owned copies. If decoding fails, the events
// delivered before the error are returned together with the *Error (or the
// callback error); callers can inspect the partial prefix and the offset.
//
// Collect is intended for tests, tooling and small responses; high
// throughput gateways should drive Parser.Feed directly.
func Collect(data []byte, opts ...Option) ([]Event, error) {
	p := New(opts...)
	var evs []Event
	err := p.Feed(data, func(ev Event) error {
		if ev.Data != nil {
			cp := bytes.Clone(ev.Data)
			ev.Data = cp
		}
		evs = append(evs, ev)
		return nil
	})
	if err != nil {
		return evs, err
	}
	if endErr := p.End(); endErr != nil {
		return evs, endErr
	}
	return evs, nil
}

// CollectChunks feeds data to a fresh Parser as explicit chunks using the
// given split sizes (a zero or negative size means one-byte chunks) and
// returns the same event stream Collect would. It is a test/utility helper
// for segmentation checks.
func CollectChunks(data []byte, chunkSize int, opts ...Option) ([]Event, error) {
	p := New(opts...)
	var evs []Event
	emit := func(ev Event) error {
		if ev.Data != nil {
			ev.Data = bytes.Clone(ev.Data)
		}
		evs = append(evs, ev)
		return nil
	}
	if chunkSize <= 0 {
		chunkSize = 1
	}
	for off := 0; off < len(data); off += chunkSize {
		end := off + chunkSize
		if end > len(data) {
			end = len(data)
		}
		if err := p.Feed(data[off:end], emit); err != nil {
			return evs, err
		}
	}
	if err := p.End(); err != nil {
		return evs, err
	}
	return evs, nil
}
