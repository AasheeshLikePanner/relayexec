package session

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"relayexec/internal/wire"
)

// readBufferSize is the per-attachment receive batch for the dedicated
// connection path. The multiplexed lane uses the same size.
const readBufferSize = 64 << 10

const (
	// Per-attachment transport queue bounds. Together they cap how much encoded
	// data one connection may hold before senders block, so a slow peer throttles
	// its own session instead of growing memory without limit.
	writerQueueBytes  = 64 << 10
	writerQueueFrames = 512
	// writev batch limit, kept well under the platform IOV_MAX.
	writerBatchFrames = 256
)

// frameSink is one attachment's transmit path. The attachment encodes each frame
// once and hands it over already framed; the sink owns the buffer from Submit
// until it has written it, and must release it on failure.
//
// This seam is what lets a single execution protocol run over a dedicated
// connection and over a shared multiplexed lane without duplicating framing.
type frameSink interface {
	// HeaderRoom is space reserved before the wire header for transport framing.
	HeaderRoom() int
	// FillPrefix writes transport framing into that reserved space.
	FillPrefix(dst []byte)
	// Submit transfers ownership of buf, blocking while the transport is full.
	Submit(buf []byte) error
	// Closed reports a permanently failed transport.
	Closed() bool
	// Shutdown discards queued data and drops this stream's transport.
	Shutdown()
	// Flush writes what is already queued, bounded by d, then stops accepting.
	Flush(d time.Duration)
}

// frameSource supplies the next inbound frame for one attachment.
type frameSource interface {
	// Next blocks until a frame arrives or the transport fails.
	Next() (wire.Frame, error)
	Close() error
}

// attachment is one live client connection bound to an execution. The sent and
// credit cursors are guarded by the execution's mu; transport state is local.
type attachment struct {
	exec *Execution
	sink frameSink
	src  frameSource
	gen  uint64
	done chan struct{}
	once sync.Once
	// closedF is read on hot paths without taking the transport lock.
	closedF atomic.Bool

	// Guarded by exec.mu.
	sentStdout uint64
	sentStderr uint64
	winStdout  uint64
	winStderr  uint64
	exitSent   bool
}

// newAttachment binds an execution to a dedicated connection.
func newAttachment(e *Execution, conn net.Conn, gen uint64) *attachment {
	return &attachment{
		exec: e,
		sink: newConnSink(conn, e.cfg.WriteTimeout),
		src:  &connSource{conn: conn, idle: e.cfg.IdleTimeout},
		gen:  gen,
		done: make(chan struct{}),
	}
}

func (a *attachment) closed() bool { return a.closedF.Load() }

// close tears the attachment down immediately, discarding queued frames. It is
// used for transport failures, where the queued bytes are unreachable anyway and
// the execution keeps them for replay instead.
func (a *attachment) close() {
	a.once.Do(func() {
		a.closedF.Store(true)
		a.sink.Shutdown()
		_ = a.src.Close()
		close(a.done)
	})
}

// gracefulClose lets the transport flush everything already queued, bounded by d,
// then closes. Termination uses it so the final EXIT frame is not discarded by a
// teardown that arrives one instruction too early.
func (a *attachment) gracefulClose(d time.Duration) {
	a.sink.Flush(d)
	a.close()
}

func (a *attachment) sendControl(f wire.Frame) error { return a.sendFrame(f) }

func (a *attachment) sendData(f wire.Frame) error { return a.sendFrame(f) }

func (a *attachment) sendFrame(f wire.Frame) error {
	if a.closed() || a.sink.Closed() {
		return net.ErrClosed
	}
	room := a.sink.HeaderRoom()
	buf := acquireFrame(room + wire.HeaderSize + len(f.Payload))
	if room > 0 {
		a.sink.FillPrefix(buf[:room])
	}
	if err := wire.PutHeader(buf[room:], f.Kind, f.Stream, f.Offset, len(f.Payload)); err != nil {
		releaseFrame(buf)
		return err
	}
	copy(buf[room+wire.HeaderSize:], f.Payload)
	return a.sink.Submit(buf)
}

// sendDataRange queues one DATA frame whose payload is supplied by fill, which
// writes directly into the frame buffer. This keeps a single copy from the replay
// log to the transport.
func (a *attachment) sendDataRange(stream uint8, off uint64, n int, fill func(dst []byte) (int, error)) error {
	if a.closed() || a.sink.Closed() {
		return net.ErrClosed
	}
	room := a.sink.HeaderRoom()
	buf := acquireFrame(room + wire.HeaderSize + n)
	if room > 0 {
		a.sink.FillPrefix(buf[:room])
	}
	got, err := fill(buf[room+wire.HeaderSize:])
	if err != nil {
		releaseFrame(buf)
		return err
	}
	if got <= 0 {
		releaseFrame(buf)
		return net.ErrClosed
	}
	buf = buf[:room+wire.HeaderSize+got]
	if err := wire.PutHeader(buf[room:], wire.KindData, stream, off, got); err != nil {
		releaseFrame(buf)
		return err
	}
	return a.sink.Submit(buf)
}

// connSink is the dedicated-connection transport: exactly one goroutine writes to
// the connection, and every other goroutine only appends already-encoded frames.
// That makes wire order equal to enqueue order, so a control frame can never
// overtake a stream operation queued before it.
type connSink struct {
	conn    net.Conn
	timeout time.Duration

	qmu     sync.Mutex
	qcond   *sync.Cond
	queue   [][]byte
	qbytes  int
	closing bool
	qerr    error
	wdone   chan struct{}
	once    sync.Once
}

func newConnSink(conn net.Conn, timeout time.Duration) *connSink {
	s := &connSink{conn: conn, timeout: timeout, wdone: make(chan struct{})}
	s.qcond = sync.NewCond(&s.qmu)
	go s.writeLoop()
	return s
}

func (s *connSink) HeaderRoom() int       { return 0 }
func (s *connSink) FillPrefix(dst []byte) {}

func (s *connSink) Closed() bool {
	s.qmu.Lock()
	defer s.qmu.Unlock()
	return s.qerr != nil || s.closing
}

func (s *connSink) Submit(buf []byte) error { return s.enqueue(buf) }

func (s *connSink) Shutdown() {
	s.once.Do(func() {
		s.qmu.Lock()
		s.closing = true
		dropped := s.queue
		s.queue = nil
		s.qbytes = 0
		s.qcond.Broadcast()
		s.qmu.Unlock()
		for _, b := range dropped {
			releaseFrame(b)
		}
		_ = s.conn.Close()
	})
}

func (s *connSink) Flush(d time.Duration) {
	s.qmu.Lock()
	s.closing = true
	s.qcond.Broadcast()
	s.qmu.Unlock()
	if d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-s.wdone:
		case <-t.C:
		}
	}
	s.Shutdown()
}

// writeLoop is the only goroutine that writes to the connection. It drains
// whatever is queued into one gather write, so N frames cost one syscall instead
// of two per frame, and it never waits for a buffer to fill: it writes as soon as
// anything is queued.
func (s *connSink) writeLoop() {
	defer close(s.wdone)
	for {
		s.qmu.Lock()
		for len(s.queue) == 0 && s.qerr == nil && !s.closing {
			s.qcond.Wait()
		}
		if len(s.queue) == 0 {
			s.qmu.Unlock()
			return
		}
		batch := s.queue
		s.queue = nil
		s.qbytes = 0
		// Wake senders blocked on queue space before doing I/O, so a slow write
		// never stalls them longer than necessary.
		s.qcond.Broadcast()
		s.qmu.Unlock()

		err := s.writeBatch(batch)
		for _, b := range batch {
			releaseFrame(b)
		}
		if err != nil {
			s.fail(err)
			return
		}
	}
}

// writeBatch performs one or more gather writes covering the whole batch. Partial
// writes are handled by net.Buffers, which advances through the buffers it has
// consumed.
func (s *connSink) writeBatch(batch [][]byte) error {
	for len(batch) > 0 {
		n := len(batch)
		if n > writerBatchFrames {
			n = writerBatchFrames
		}
		chunk := batch[:n]
		batch = batch[n:]
		bufs := make(net.Buffers, len(chunk))
		copy(bufs, chunk)
		_ = s.conn.SetWriteDeadline(time.Now().Add(s.timeout))
		if _, err := bufs.WriteTo(s.conn); err != nil {
			return err
		}
	}
	return nil
}

// fail records a permanent transport error and releases blocked senders. The
// execution's replay data is untouched: only an acknowledgement from the client
// may release it.
func (s *connSink) fail(err error) {
	s.qmu.Lock()
	if s.qerr == nil {
		s.qerr = err
	}
	s.qcond.Broadcast()
	s.qmu.Unlock()
	s.Shutdown()
}

// enqueue appends an encoded frame, blocking while the queue is full. Callers
// must not hold the execution lock here; every call site releases it first.
func (s *connSink) enqueue(buf []byte) error {
	s.qmu.Lock()
	for s.qerr == nil && !s.closing && (s.qbytes+len(buf) > writerQueueBytes || len(s.queue) >= writerQueueFrames) {
		s.qcond.Wait()
	}
	if s.qerr != nil {
		err := s.qerr
		s.qmu.Unlock()
		releaseFrame(buf)
		return err
	}
	if s.closing {
		s.qmu.Unlock()
		releaseFrame(buf)
		return net.ErrClosed
	}
	s.queue = append(s.queue, buf)
	s.qbytes += len(buf)
	s.qcond.Signal()
	s.qmu.Unlock()
	return nil
}

// connSource reads frames from a dedicated connection. Reads are batched through
// a buffered reader: reading frames straight from the socket cost two syscalls
// per frame, which profiling attributed to ~29% of total CPU. The buffer belongs
// to one attachment, so a reattach always starts with an empty one.
type connSource struct {
	conn net.Conn
	idle time.Duration
	br   *bufio.Reader
}

func (c *connSource) Next() (wire.Frame, error) {
	if c.br == nil {
		c.br = bufio.NewReaderSize(c.conn, readBufferSize)
	}
	if c.idle > 0 {
		_ = c.conn.SetReadDeadline(time.Now().Add(c.idle))
	}
	return wire.ReadFrame(c.br)
}

func (c *connSource) Close() error { return c.conn.Close() }

// Frame buffer pooling keeps the hot path allocation-free without ever sharing a
// buffer between concurrent writers: a buffer is owned by exactly one sender from
// acquire until the transport has finished with it.
var framePool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, wire.HeaderSize+wire.MaxDataPayload)
		return &b
	},
}

func acquireFrame(size int) []byte {
	p := framePool.Get().(*[]byte)
	if cap(*p) < size {
		return make([]byte, size)
	}
	return (*p)[:size]
}

func releaseFrame(b []byte) {
	if cap(b) < wire.HeaderSize+wire.MaxDataPayload {
		return
	}
	s := b[:0]
	framePool.Put(&s)
}
