package cbor

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestSlowConsumerIsolation is the deterministic isolation check: one
// connection's caller blocks inside its event callback (a slow reader).
// Parser.Feed is synchronous and a Parser owns no package-level mutable
// state or lock, so that parked callback must not stall any other
// connection. The strict 1.5x latency-ratio gate at 1000 connections lives
// in cmd/cborverify (section 7), where the larger sample is stable.
func TestSlowConsumerIsolation(t *testing.T) {
	const slowEvents = 32
	stream := bytes.Repeat([]byte{0x01}, slowEvents) // CBOR sequence of uint(1)

	slowP := New()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var slowCount int64
	slowDone := make(chan error, 1)
	go func() {
		err := slowP.Feed(stream, func(ev Event) error {
			if ev.Kind == KindUint {
				atomic.AddInt64(&slowCount, 1)
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release // the slow caller is parked here until the test releases it
			}
			return nil
		})
		slowDone <- err
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("slow connection never entered its event callback")
	}

	// While the slow callback is parked, drive 128 other connections to
	// completion, each with its own Parser and chunking.
	const n = 128
	var wg sync.WaitGroup
	var errs int64
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := New()
			got := 0
			emit := func(ev Event) error {
				if ev.Kind == KindUint {
					got++
				}
				return nil
			}
			size := 1 + i%7
			for off := 0; off < len(stream); off += size {
				end := off + size
				if end > len(stream) {
					end = len(stream)
				}
				if err := p.Feed(stream[off:end], emit); err != nil {
					atomic.AddInt64(&errs, 1)
					return
				}
			}
			if err := p.End(); err != nil {
				atomic.AddInt64(&errs, 1)
				return
			}
			if got != slowEvents {
				atomic.AddInt64(&errs, 1)
			}
		}(i)
	}
	wg.Wait()
	healthyElapsed := time.Since(start)
	if errs != 0 {
		t.Fatalf("healthy connections reported errors: %d", errs)
	}
	if healthyElapsed > 5*time.Second {
		t.Fatalf("healthy connections were stalled by the blocked peer: %v", healthyElapsed)
	}
	t.Logf("128 healthy connections decoded while one callback was parked: %v", healthyElapsed)

	// Release the slow connection; a closed channel unblocks every later
	// callback immediately, so the whole stream finishes.
	close(release)
	select {
	case err := <-slowDone:
		if err != nil {
			t.Fatalf("slow connection Feed after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("slow connection did not finish after release")
	}
	if got := atomic.LoadInt64(&slowCount); got != slowEvents {
		t.Fatalf("slow connection events = %d want %d", got, slowEvents)
	}
}

// TestThousandConnectionsOwnState opens 1000 parsers concurrently, each with
// its own byte stream and event counter; every event must belong to exactly
// its connection (kind/value/offset checked per connection).
func TestThousandConnectionsOwnState(t *testing.T) {
	const n = 1000
	stream := make([]byte, 200)
	for i := range stream {
		stream[i] = 0x01 // each byte is uint(1), a CBOR sequence
	}
	var wg sync.WaitGroup
	var errs int64
	var matched int64
	for id := 0; id < n; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p := New()
			got := 0
			emit := func(ev Event) error {
				if ev.Kind == KindUint {
					got++
					if ev.Uint != 1 || ev.Offset != int64(got-1) {
						atomic.AddInt64(&errs, 1)
					}
				}
				return nil
			}
			size := 1 + (id % 37) // fixed but per-connection chunking
			for off := 0; off < len(stream); off += size {
				end := off + size
				if end > len(stream) {
					end = len(stream)
				}
				if err := p.Feed(stream[off:end], emit); err != nil {
					atomic.AddInt64(&errs, 1)
					return
				}
			}
			if err := p.End(); err != nil {
				atomic.AddInt64(&errs, 1)
				return
			}
			if got != len(stream) {
				atomic.AddInt64(&errs, 1)
			}
			atomic.AddInt64(&matched, 1)
		}(id)
	}
	wg.Wait()
	if errs != 0 || matched != n {
		t.Fatalf("connections with errors/ownership issues: errs=%d matched=%d/%d", errs, matched, n)
	}
}

// TestConcurrentParsersSharedCorpus runs the same rich corpus through many
// independent parsers concurrently (race detector friendly).
func TestConcurrentParsersSharedCorpus(t *testing.T) {
	data := inferenceResponse()
	want := mustCollect(t, data)
	const n = 64
	var wg sync.WaitGroup
	var fail int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := New()
			got := feedChunks(t, p, fixedChunks(data, 1+(i%13)))
			if len(got) != len(want) {
				atomic.AddInt64(&fail, 1)
				return
			}
			for j := range want {
				w, g := want[j], got[j]
				if w.Kind != g.Kind || w.Offset != g.Offset || w.Uint != g.Uint || w.Bits != g.Bits ||
					w.Width != g.Width || !equalBytes(w.Data, g.Data) {
					atomic.AddInt64(&fail, 1)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if fail != 0 {
		t.Fatalf("%d parsers failed concurrent decode", fail)
	}
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
