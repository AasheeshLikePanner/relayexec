// Package replay is a bounded byte log with absolute offsets.
//
// It never evicts unacknowledged bytes. Append fails when full; a caller must
// acknowledge a prefix to make space. The implementation is not internally
// synchronized: the owner (a session or client stream) provides locking.
//
// The backing buffer is allocated on the first Append, so a session that never
// transfers data costs nothing and a retained tombstone can release its buffer.
package replay

import (
	"errors"
	"math"
)

var (
	ErrFull   = errors.New("replay: capacity exhausted")
	ErrRange  = errors.New("replay: offset outside retained range")
	ErrOffset = errors.New("replay: offset overflow")
)

// Log retains bytes in the absolute range [base, end). It stores at most
// capacity bytes. ReadAt returns retained bytes; Ack drops a prefix and
// advances base.
type Log struct {
	buf      []byte
	capacity int
	start    int
	size     int
	base     uint64
	end      uint64
}

func New(capacity int) (*Log, error) {
	if capacity <= 0 {
		return nil, errors.New("replay: capacity must be positive")
	}
	return &Log{capacity: capacity}, nil
}

func (l *Log) Cap() int { return l.capacity }

func (l *Log) Bounds() (base, end uint64) { return l.base, l.end }

func (l *Log) Len() int { return l.size }

func (l *Log) Available() int { return l.capacity - l.size }

// ensure allocates the backing buffer on first use.
func (l *Log) ensure() {
	if l.buf == nil {
		l.buf = make([]byte, l.capacity)
	}
}

// Append copies p to the end of the log. It allocates at most once and never
// grows past the configured capacity.
func (l *Log) Append(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if uint64(len(p)) > math.MaxUint64-l.end {
		return ErrOffset
	}
	if len(p) > l.Available() {
		return ErrFull
	}
	l.ensure()
	n := copy(l.buf[(l.start+l.size)%len(l.buf):], p)
	if n < len(p) {
		n += copy(l.buf, p[n:])
	}
	l.size += len(p)
	l.end += uint64(len(p))
	return nil
}

// ReadAt copies bytes starting at absolute offset off. It returns the number
// copied, which is capped at the retained range. off must be within
// [base, end]; a read at end returns 0.
func (l *Log) ReadAt(off uint64, p []byte) (int, error) {
	if off < l.base || off > l.end {
		return 0, ErrRange
	}
	max := l.end - off
	n := len(p)
	if uint64(n) > max {
		n = int(max)
	}
	if n == 0 || l.buf == nil {
		return 0, nil
	}
	pos := (l.start + int(off-l.base)) % len(l.buf)
	copied := copy(p, l.buf[pos:])
	if copied < n {
		copied += copy(p[copied:], l.buf[:n-copied])
	}
	return n, nil
}

// Ack advances base to off, dropping that prefix. off must be in
// [base, end].
func (l *Log) Ack(off uint64) error {
	if off < l.base || off > l.end {
		return ErrRange
	}
	drop := int(off - l.base)
	if drop == 0 {
		return nil
	}
	if l.buf != nil {
		l.start = (l.start + drop) % len(l.buf)
	}
	l.size -= drop
	l.base = off
	if l.size == 0 {
		l.start = 0
	}
	return nil
}

// Reset clears all retained data and sets the next offset to zero.
func (l *Log) Reset() {
	l.start = 0
	l.size = 0
	l.base = 0
	l.end = 0
}

// Release frees the backing buffer while retaining capacity accounting. It is
// used when a session becomes a tombstone so its memory is returned.
func (l *Log) Release() {
	l.Reset()
	l.buf = nil
}
