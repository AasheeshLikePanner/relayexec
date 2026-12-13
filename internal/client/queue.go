package client

import (
	"errors"
	"sync"
)

var (
	errQueueClosed = errors.New("client: queue closed")
	errQueueFull   = errors.New("client: queue capacity exceeded")
)

// byteQueue is a bounded FIFO of copied byte chunks consumed by one sink
// worker. Push never blocks; the connection's advertised WINDOW keeps the
// broker within capacity. Close discards uncommitted chunks.
type byteQueue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	chunks  [][]byte
	bytes   int
	cap     int
	closed  bool
	discard bool
}

func newByteQueue(capacity int) *byteQueue {
	q := &byteQueue{cap: capacity}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *byteQueue) push(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return errQueueClosed
	}
	if q.bytes+len(p) > q.cap {
		return errQueueFull
	}
	b := make([]byte, len(p))
	copy(b, p)
	q.chunks = append(q.chunks, b)
	q.bytes += len(b)
	q.cond.Signal()
	return nil
}

// pop blocks until a chunk is available. It returns false when the queue is
// closed and empty, or immediately when close discarded pending chunks.
func (q *byteQueue) pop() ([]byte, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		if q.closed && (len(q.chunks) == 0 || q.discard) {
			return nil, false
		}
		if len(q.chunks) > 0 {
			b := q.chunks[0]
			q.chunks[0] = nil
			q.chunks = q.chunks[1:]
			q.bytes -= len(b)
			return b, true
		}
		q.cond.Wait()
	}
}

func (q *byteQueue) close(discard bool) {
	q.mu.Lock()
	q.closed = true
	q.discard = discard
	if discard {
		q.chunks = nil
		q.bytes = 0
	}
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *byteQueue) buffered() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}
