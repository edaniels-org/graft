package graft

import (
	"bytes"
	"io"
	"sync"
	"time"

	"github.com/edaniels/graft/errors"
)

var errOutputRingReadCanceled = errors.NewBare("output ring read canceled")

// outputRing is a bounded, append-only byte buffer addressed by absolute
// offsets that supports blocking tail reads. It retains the most recent
// capacity bytes; the absolute offset of the first retained byte advances as
// older data is evicted. It is what keeps a command's output continuously
// drained (so the process never blocks on a full pty/pipe) while allowing a
// client to attach later and replay from an offset.
type outputRing struct {
	mu       sync.Mutex
	buf      []byte // retained bytes; buf[0] is at absolute offset start
	start    uint64 // absolute offset of buf[0]
	capacity int
	closed   bool
	notify   chan struct{} // closed and replaced on each write/close

	// lossless switches Write from evict-oldest to TCP-like backpressure:
	// only bytes the consumer confirmed (below released) may be evicted, and
	// a Write that cannot make progress blocks until space is released or the
	// ring closes.
	lossless bool
	released uint64        // absolute offset below which data is confirmed consumed
	space    chan struct{} // closed and replaced on release/close to wake writers
	full     bool          // whether the last write found no room
	lastFull time.Time     // when a write last found room after one that did not
}

func newOutputRing(capacity int) *outputRing {
	return newOutputRingAt(capacity, 0)
}

// newOutputRingAt returns an empty ring whose first byte will be at the
// absolute offset start.
func newOutputRingAt(capacity int, start uint64) *outputRing {
	return &outputRing{
		capacity: capacity,
		start:    start,
		released: start,
		notify:   make(chan struct{}),
		space:    make(chan struct{}),
	}
}

// writeAt appends p, whose first byte is at the absolute offset, to an
// evicting ring. Bytes below the ring's end are already held and skipped. An
// offset past the end means the bytes in between were lost, so the ring drops
// what it holds and restarts at offset. Only one goroutine may call writeAt.
func (r *outputRing) writeAt(offset uint64, p []byte) {
	r.mu.Lock()
	end := r.start + uint64(len(r.buf))

	switch {
	case offset > end:
		r.buf = r.buf[:0]
		r.start = offset
	case offset < end:
		held := end - offset
		if held >= uint64(len(p)) {
			r.mu.Unlock()

			return
		}

		p = p[held:]
	}

	r.mu.Unlock()

	_, _ = r.writeEvicting(p) //nolint:errcheck // a closed ring drops late output
}

// setLossless enables backpressure mode. Must be called before any writes.
func (r *outputRing) setLossless() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.lossless = true
}

// setReleased marks all output below the absolute offset as confirmed
// consumed, allowing lossless writers to reuse that space.
func (r *outputRing) setReleased(offset uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if offset <= r.released {
		return
	}

	r.released = offset

	if r.closed {
		// Close already released the space channel; late acks (e.g. a client
		// confirming the final bytes after EOF) have nothing to wake.
		return
	}

	close(r.space)
	r.space = make(chan struct{})
}

// discard is setReleased, and also forgets the data, for a ring from which nobody reads it again.
func (r *outputRing) discard(offset uint64) {
	r.setReleased(offset)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.released > r.start {
		drop := min(r.released-r.start, uint64(len(r.buf)))
		r.start += drop
		r.buf = r.buf[drop:]
	}

	if len(r.buf) == 0 {
		r.buf = nil
	}
}

// Write appends p. In the default mode the oldest bytes beyond capacity are
// evicted; in lossless mode only released bytes may be evicted and the write
// blocks until it can complete without losing unconfirmed data.
func (r *outputRing) Write(p []byte) (int, error) {
	if !r.lossless {
		return r.writeEvicting(p)
	}

	return r.writeLossless(p)
}

func (r *outputRing) writeEvicting(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return 0, errors.New("output ring is closed")
	}

	if len(p) >= r.capacity {
		r.start += uint64(len(r.buf)) + uint64(len(p)-r.capacity) //nolint:gosec // non-negative by the branch condition
		r.buf = append(r.buf[:0], p[len(p)-r.capacity:]...)
	} else {
		r.buf = append(r.buf, p...)
		if over := len(r.buf) - r.capacity; over > 0 {
			r.start += uint64(over)
			r.buf = append(r.buf[:0], r.buf[over:]...)
		}
	}

	close(r.notify)
	r.notify = make(chan struct{})

	return len(p), nil
}

func (r *outputRing) writeLossless(p []byte) (int, error) {
	written := 0

	for written < len(p) {
		n, space, err := r.writeSome(p[written:])
		if err != nil {
			return written, err
		}

		written += n

		if n == 0 {
			<-space
		}
	}

	return written, nil
}

// writeSome writes as much of p as fits now without losing unconfirmed data, and returns how much that is. If it is
// nothing, the returned channel is closed once there may be room.
func (r *outputRing) writeSome(p []byte) (int, <-chan struct{}, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return 0, nil, errors.New("output ring is closed")
	}

	// Free space plus whatever confirmed data may be evicted.
	evictable := 0
	if r.released > r.start {
		evictable = min(int(r.released-r.start), len(r.buf)) //nolint:gosec // bounded by len(buf)
	}

	n := min(r.capacity-len(r.buf)+evictable, len(p))

	if n <= 0 {
		r.full = true

		return 0, r.space, nil
	}

	if r.full {
		r.full = false
		r.lastFull = time.Now()
	}

	if over := len(r.buf) + n - r.capacity; over > 0 {
		r.start += uint64(over)
		r.buf = append(r.buf[:0], r.buf[over:]...)
	}

	r.buf = append(r.buf, p[:n]...)

	close(r.notify)
	r.notify = make(chan struct{})

	return n, nil, nil
}

// wasFull returns whether a lossless write waits for the consumer, or did less than the given time ago.
func (r *outputRing) wasFull(within time.Duration) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.full || time.Since(r.lastFull) < within
}

// waitReleased waits until data past the absolute offset is confirmed, and returns the offset up to which it is. It
// returns false if the ring or cancel is closed first.
func (r *outputRing) waitReleased(offset uint64, cancel <-chan struct{}) (uint64, bool) {
	for {
		r.mu.Lock()
		released, closed, space := r.released, r.closed, r.space
		r.mu.Unlock()

		if released > offset {
			return released, true
		}

		if closed {
			return 0, false
		}

		select {
		case <-space:
		case <-cancel:
			return 0, false
		}
	}
}

// Close marks the ring as complete; blocked and future end-of-data reads
// return io.EOF.
func (r *outputRing) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return
	}

	r.closed = true

	close(r.notify)
	close(r.space)
}

// StartOffset returns the absolute offset of the earliest retained byte.
func (r *outputRing) StartOffset() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.start
}

// releasedOffset returns the absolute offset below which data is confirmed consumed.
func (r *outputRing) releasedOffset() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.released
}

// EndOffset returns the absolute offset one past the last written byte.
func (r *outputRing) EndOffset() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.start + uint64(len(r.buf))
}

// retained returns a copy of the bytes the ring holds and the absolute offset of the first one.
func (r *outputRing) retained() ([]byte, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return bytes.Clone(r.buf), r.start
}

// lastLines returns the last count lines of data. A last line without a newline counts as one.
func lastLines(data []byte, count int) []byte {
	if count <= 0 {
		return nil
	}

	end := len(bytes.TrimSuffix(data, []byte("\n")))

	for range count {
		end = bytes.LastIndexByte(data[:end], '\n')
		if end < 0 {
			return data
		}
	}

	return data[end+1:]
}

// ReadAt returns a copy of the data available at the given absolute offset. If
// that offset has been evicted, reading begins at the earliest retained byte
// and gotOffset reports where the returned data actually starts. When no data
// is available at the offset, ReadAt blocks until data is written, the ring is
// closed (io.EOF), or cancel is closed (errOutputRingReadCanceled).
func (r *outputRing) ReadAt(offset uint64, cancel <-chan struct{}) ([]byte, uint64, error) {
	for {
		r.mu.Lock()

		if offset < r.start {
			offset = r.start
		}

		if offset < r.start+uint64(len(r.buf)) {
			data := make([]byte, r.start+uint64(len(r.buf))-offset)
			copy(data, r.buf[offset-r.start:])
			r.mu.Unlock()

			return data, offset, nil
		}

		if r.closed {
			r.mu.Unlock()

			return nil, offset, io.EOF
		}

		notify := r.notify
		r.mu.Unlock()

		select {
		case <-notify:
		case <-cancel:
			return nil, offset, errors.Wrap(errOutputRingReadCanceled)
		}
	}
}
