package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"relayexec/internal/wire"
)

// readBufferSize is the per-attempt receive batch. One buffered reader per
// connection turns the read path from per-frame syscalls into per-buffer ones.
const readBufferSize = 64 << 10

type attempt struct {
	c    *Client
	st   *state
	ctx  context.Context
	conn net.Conn

	done      chan struct{}
	closeOnce sync.Once
	closedF   atomic.Bool
	wmu       sync.Mutex
	wg        sync.WaitGroup

	// Guarded by st.mu.
	stdinWindow   uint64
	sentIn        uint64
	finSent       bool
	recvOut       uint64
	recvErr       uint64
	authorizedOut uint64
	authorizedErr uint64

	qOut *byteQueue
	qErr *byteQueue

	// br batches connection reads. Reading frames straight from the socket cost
	// two syscalls per frame, which profiling attributed to ~29% of total CPU on
	// a 500-session run. The buffer is per attempt, so a reconnected transport
	// always starts with an empty one and can never replay stale bytes.
	br *bufio.Reader

	progress chan struct{}

	errMu          sync.Mutex
	err            error
	cancelSent     bool
	cancelAcked    bool
	cancelTimedOut bool
	cancelTimer    *time.Timer
}

func newAttempt(ctx context.Context, c *Client, st *state, conn net.Conn) *attempt {
	return &attempt{
		c:        c,
		st:       st,
		ctx:      ctx,
		conn:     conn,
		br:       bufio.NewReaderSize(conn, readBufferSize),
		done:     make(chan struct{}),
		progress: make(chan struct{}, 1),
	}
}

func (a *attempt) closed() bool { return a.closedF.Load() }

func (a *attempt) setErr(err error) {
	if err == nil {
		return
	}
	a.errMu.Lock()
	if a.err == nil {
		a.err = err
	}
	a.errMu.Unlock()
}

func (a *attempt) lastErr() error {
	a.errMu.Lock()
	defer a.errMu.Unlock()
	if a.err != nil {
		return a.err
	}
	return net.ErrClosed
}

func (a *attempt) close() {
	a.closeOnce.Do(func() {
		a.closedF.Store(true)
		_ = a.conn.Close()
		if a.qOut != nil {
			a.qOut.close(true)
		}
		if a.qErr != nil {
			a.qErr.close(true)
		}
		a.errMu.Lock()
		if a.cancelTimer != nil {
			a.cancelTimer.Stop()
		}
		a.errMu.Unlock()
		close(a.done)
		a.st.mu.Lock()
		a.st.cond.Broadcast()
		a.st.mu.Unlock()
	})
}

func (a *attempt) sendFrame(f wire.Frame) error {
	return a.sendFrames(f)
}

// sendFrames encodes every frame into one buffer and writes it with a single
// syscall. ACK and WINDOW are cumulative absolute offsets, so sending them
// together is equivalent to sending them separately while halving the syscalls
// and taking the write lock once.
func (a *attempt) sendFrames(fs ...wire.Frame) error {
	if len(fs) == 0 {
		return nil
	}
	if a.closed() {
		return net.ErrClosed
	}
	total := 0
	for _, f := range fs {
		if err := f.Validate(); err != nil {
			return err
		}
		total += wire.HeaderSize + len(f.Payload)
	}
	buf := acquireCtrlBuf(total)
	defer releaseCtrlBuf(buf)
	out := buf[:0]
	for _, f := range fs {
		var err error
		out, err = wire.EncodeFrame(out, f)
		if err != nil {
			return err
		}
	}
	a.wmu.Lock()
	defer a.wmu.Unlock()
	if a.closed() {
		return net.ErrClosed
	}
	_ = a.conn.SetWriteDeadline(time.Now().Add(a.c.cfg.WriteTimeout))
	if _, err := writeChunk(a.conn, out); err != nil {
		a.setErr(err)
		a.close()
		return err
	}
	return nil
}

// Control frames are small and frequent, so their batch buffers are pooled
// rather than allocated per acknowledgement.
var ctrlBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

func acquireCtrlBuf(size int) []byte {
	p := ctrlBufPool.Get().(*[]byte)
	if cap(*p) < size {
		return make([]byte, size)
	}
	return (*p)[:size]
}

func releaseCtrlBuf(b []byte) {
	if cap(b) < 512 {
		return
	}
	s := b[:0]
	ctrlBufPool.Put(&s)
}

func (a *attempt) signal() {
	select {
	case a.progress <- struct{}{}:
	default:
	}
}

func (a *attempt) stopCancelTimer() {
	a.errMu.Lock()
	if a.cancelTimer != nil {
		a.cancelTimer.Stop()
		a.cancelTimer = nil
	}
	a.errMu.Unlock()
}

func (a *attempt) cancelDetail() (sent, acked, timedOut bool) {
	a.errMu.Lock()
	defer a.errMu.Unlock()
	return a.cancelSent, a.cancelAcked, a.cancelTimedOut
}

func (c *Client) runAttempt(ctx context.Context, conn net.Conn, st *state, stdout, stderr io.Writer) (*Result, error) {
	a := newAttempt(ctx, c, st, conn)
	defer func() {
		a.close()
		a.wg.Wait()
	}()

	_ = conn.SetDeadline(time.Now().Add(c.cfg.HandshakeTimeout))
	var (
		ack wire.HelloAck
		f   wire.Frame
		err error
	)
	if mc, ok := conn.(interface {
		MuxStream() bool
		BrokerInstance() string
	}); ok && mc.MuxStream() {
		// The lane already performed the broker handshake once for every stream on
		// it, so this stream opens directly with START or RESUME.
		ack = wire.HelloAck{
			Instance:  mc.BrokerInstance(),
			Version:   wire.Version,
			MaxData:   wire.MaxDataPayload,
			MaxCtrl:   wire.MaxControlPayload,
			Reconnect: true,
		}
	} else {
		if err = a.sendFrame(wire.Frame{Kind: wire.KindHello, Stream: wire.StreamControl}); err != nil {
			return nil, &transportError{err: err}
		}
		if f, err = wire.ReadFrame(a.br); err != nil {
			return nil, &transportError{err: err}
		}
		if f.Kind != wire.KindHelloAck {
			return nil, wire.ProtoErr(wire.CodeBadState, fmt.Sprintf("expected HELLO_ACK, got %s", f.Kind), false)
		}
		if err = wire.DecodeJSON(f.Payload, &ack); err != nil {
			return nil, err
		}
	}
	if ack.Version != wire.Version || !wire.ValidID(ack.Instance) || ack.MaxData <= 0 || ack.MaxCtrl <= 0 {
		return nil, wire.ProtoErr(wire.CodeBadState, "invalid broker identity handshake", false)
	}

	st.mu.Lock()
	known := st.instance
	started := st.startSent
	if known != "" && ack.Instance != known {
		st.mu.Unlock()
		if started {
			return nil, &Error{
				Code:    wire.CodeUnknownOutcome,
				Message: "broker instance changed; refusing to start or resume automatically",
				Unknown: true,
			}
		}
		st.mu.Lock()
		st.instance = ack.Instance
	}
	if st.instance == "" {
		st.instance = ack.Instance
	}
	useResume := st.readySeen
	deliveredOut, deliveredErr := st.deliveredOut, st.deliveredErr
	if !useResume {
		// Record intent conservatively before the write: a partial frame may
		// still have reached the broker.
		st.startSent = true
	}
	st.mu.Unlock()

	if !useResume {
		payload, err := wire.EncodeJSON(wire.Start{
			Instance:  ack.Instance,
			Execution: st.id,
			Secret:    st.secret,
			Spec:      st.spec,
		})
		if err != nil {
			return nil, &Error{Code: wire.CodeMalformed, Message: "START does not fit in a control frame", Cause: err}
		}
		if err := a.sendFrame(wire.Frame{Kind: wire.KindStart, Stream: wire.StreamControl, Payload: payload}); err != nil {
			return nil, &transportError{err: err}
		}
	} else {
		payload, err := wire.EncodeJSON(wire.Resume{
			Instance:        ack.Instance,
			Execution:       st.id,
			Secret:          st.secret,
			StdoutDelivered: deliveredOut,
			StderrDelivered: deliveredErr,
		})
		if err != nil {
			return nil, &Error{Code: wire.CodeMalformed, Message: "RESUME does not fit in a control frame", Cause: err}
		}
		if err := a.sendFrame(wire.Frame{Kind: wire.KindResume, Stream: wire.StreamControl, Payload: payload}); err != nil {
			return nil, &transportError{err: err}
		}
	}

	f, err = wire.ReadFrame(a.br)
	if err != nil {
		return nil, &transportError{err: err}
	}
	if f.Kind == wire.KindError {
		return nil, a.remoteError(f)
	}
	if f.Kind != wire.KindReady {
		return nil, wire.ProtoErr(wire.CodeBadState, fmt.Sprintf("expected READY, got %s", f.Kind), false)
	}
	var ready wire.Ready
	if err := wire.DecodeJSON(f.Payload, &ready); err != nil {
		return nil, err
	}
	if err := a.reconcile(&ready); err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})

	a.qOut = newByteQueue(c.cfg.OutputCapacity)
	a.qErr = newByteQueue(c.cfg.OutputCapacity)

	st.mu.Lock()
	a.recvOut = st.deliveredOut
	a.recvErr = st.deliveredErr
	a.authorizedOut = st.deliveredOut + uint64(c.cfg.OutputCapacity)
	a.authorizedErr = st.deliveredErr + uint64(c.cfg.OutputCapacity)
	a.stdinWindow = ready.Stdin.Written
	a.sentIn = ready.Stdin.Accepted
	winOut, winErr := a.authorizedOut, a.authorizedErr
	st.attachments++
	st.mu.Unlock()

	a.wg.Add(2)
	go a.sinkLoop(wire.StreamStdout, a.qOut, stdout)
	go a.sinkLoop(wire.StreamStderr, a.qErr, stderr)

	if err := a.sendFrame(wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdout, Offset: winOut}); err != nil {
		return nil, &transportError{err: err}
	}
	if err := a.sendFrame(wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStderr, Offset: winErr}); err != nil {
		return nil, &transportError{err: err}
	}

	a.wg.Add(1)
	go a.stdinLoop()
	a.wg.Add(1)
	go a.keepAlive()
	a.wg.Add(1)
	go a.watchCancel()

	return a.readLoop()
}

func (a *attempt) reconcile(ready *wire.Ready) error {
	st := a.st
	st.mu.Lock()
	defer st.mu.Unlock()

	if ready.Instance != st.instance || ready.Execution != st.id {
		return wire.ProtoErr(wire.CodeBadState, "READY identity does not match", false)
	}
	if ready.Generation == 0 || ready.Generation < st.generation {
		return wire.ProtoErr(wire.CodeBadState, "READY generation is not monotonic", false)
	}
	st.generation = ready.Generation
	if ready.StartCount != 1 {
		return &Error{
			Code:    wire.CodeBadState,
			Message: fmt.Sprintf("broker reports start_count=%d; expected exactly one launch", ready.StartCount),
		}
	}
	if !st.startSent {
		return wire.ProtoErr(wire.CodeBadState, "READY before START was sent", false)
	}

	accepted := ready.Stdin.Accepted
	base, end := st.inLog.Bounds()
	if accepted < base {
		return &Error{
			Code:    wire.CodeRetentionGap,
			Message: fmt.Sprintf("broker accepted offset %d is below client retained base %d; input cannot be replayed", accepted, base),
		}
	}
	if accepted > end || accepted > st.inProduced {
		return wire.ProtoErr(wire.CodeBadOffset, "broker accepted offset is ahead of produced input", false)
	}
	if accepted > base {
		if err := st.inLog.Ack(accepted); err != nil {
			return wire.ProtoErr(wire.CodeInternal, "advance input retention: "+err.Error(), false)
		}
	}
	st.inAccepted = accepted
	if ready.Stdin.FinRecorded {
		if ready.Stdin.FinLength != st.inProduced {
			return wire.ProtoErr(wire.CodeFinConflict, fmt.Sprintf("broker FIN length %d does not match produced %d", ready.Stdin.FinLength, st.inProduced), false)
		}
		st.finRecorded = true
		st.finLength = ready.Stdin.FinLength
	} else if st.finRecorded {
		return wire.ProtoErr(wire.CodeFinConflict, "broker lost a previously recorded FIN", false)
	}
	st.stdinClosed = ready.Stdin.PipeClosed
	st.stdinFailure = ready.Stdin.Failure
	if ready.Stdin.PipeClosed && !(ready.Stdin.FinRecorded && ready.Stdin.FinLength == st.inProduced) {
		// The process or its stdin pipe ended before a clean FIN; do not pull
		// more data from the local producer than the execution can consume.
		st.stopInput = true
	}

	if ready.Stdout.Base > st.deliveredOut || ready.Stdout.End < st.deliveredOut {
		return &Error{
			Code:    wire.CodeRetentionGap,
			Message: fmt.Sprintf("stdout delivered cursor %d outside broker range %d..%d", st.deliveredOut, ready.Stdout.Base, ready.Stdout.End),
		}
	}
	if ready.Stderr.Base > st.deliveredErr || ready.Stderr.End < st.deliveredErr {
		return &Error{
			Code:    wire.CodeRetentionGap,
			Message: fmt.Sprintf("stderr delivered cursor %d outside broker range %d..%d", st.deliveredErr, ready.Stderr.Base, ready.Stderr.End),
		}
	}
	if ready.Exit != nil {
		x := wire.Exit{
			State:          ready.State,
			Code:           ready.Exit.Code,
			Signal:         ready.Exit.Signal,
			StdoutLength:   ready.Exit.StdoutLength,
			StderrLength:   ready.Exit.StderrLength,
			OutputComplete: ready.Exit.OutputComplete,
			Reason:         ready.Exit.Reason,
			Stdin:          ready.Exit.Stdin,
		}
		if err := st.setExitLocked(&x); err != nil {
			return err
		}
	}
	if st.exit != nil {
		if st.exit.StdoutLength != ready.Stdout.End || st.exit.StderrLength != ready.Stderr.End {
			return wire.ProtoErr(wire.CodeBadState, "terminal output lengths disagree with READY ranges", false)
		}
		if st.deliveredOut > st.exit.StdoutLength || st.deliveredErr > st.exit.StderrLength {
			return wire.ProtoErr(wire.CodeBadState, "delivered cursor is beyond terminal output length", false)
		}
	}
	st.lastReady = *ready
	st.readySeen = true
	st.cond.Broadcast()
	return nil
}

func (a *attempt) readLoop() (*Result, error) {
	for {
		if a.closed() {
			return nil, &transportError{err: a.lastErr()}
		}
		_ = a.conn.SetReadDeadline(time.Now().Add(a.c.cfg.IdleTimeout))
		f, err := wire.ReadFrame(a.br)
		if err != nil {
			a.setErr(err)
			return nil, &transportError{err: err}
		}
		switch f.Kind {
		case wire.KindData:
			if err := a.handleData(f); err != nil {
				return nil, err
			}
		case wire.KindExit:
			if f.Stream != wire.StreamControl {
				return nil, wire.ProtoErr(wire.CodeBadStream, "EXIT must use control", false)
			}
			var x wire.Exit
			if err := wire.DecodeJSON(f.Payload, &x); err != nil {
				return nil, err
			}
			if err := a.recordExit(&x); err != nil {
				return nil, err
			}
			a.stopCancelTimer()
		case wire.KindAck:
			if f.Stream != wire.StreamStdin {
				return nil, wire.ProtoErr(wire.CodeBadStream, "broker ACK must use stdin", false)
			}
			if err := a.handleAck(f.Offset); err != nil {
				return nil, err
			}
		case wire.KindWindow:
			if f.Stream != wire.StreamStdin {
				return nil, wire.ProtoErr(wire.CodeBadStream, "broker WINDOW must use stdin", false)
			}
			if err := a.handleWindow(f.Offset); err != nil {
				return nil, err
			}
		case wire.KindFinAck:
			if f.Stream != wire.StreamStdin {
				return nil, wire.ProtoErr(wire.CodeBadStream, "FIN_ACK must use stdin", false)
			}
			var fa wire.FinAck
			if err := wire.DecodeJSON(f.Payload, &fa); err != nil {
				return nil, err
			}
			if err := a.handleFinAck(&fa); err != nil {
				return nil, err
			}
		case wire.KindCancelAck:
			a.errMu.Lock()
			a.cancelAcked = true
			a.errMu.Unlock()
		case wire.KindError:
			rerr := a.remoteError(f)
			if done, res, ferr := a.maybeComplete(); done {
				return res, ferr
			}
			return nil, rerr
		default:
			return nil, wire.ProtoErr(wire.CodeBadState, fmt.Sprintf("unexpected frame %s after READY", f.Kind), false)
		}
		done, res, ferr := a.maybeComplete()
		if done {
			return res, ferr
		}
	}
}

func (a *attempt) handleData(f wire.Frame) error {
	if f.Stream != wire.StreamStdout && f.Stream != wire.StreamStderr {
		return wire.ProtoErr(wire.CodeBadStream, "OUTPUT DATA must use stdout or stderr", false)
	}
	st := a.st
	st.mu.Lock()
	recv := a.recvOut
	var authorized uint64
	if f.Stream == wire.StreamStderr {
		recv = a.recvErr
		authorized = a.authorizedErr
	} else {
		authorized = a.authorizedOut
	}
	if f.Offset > recv {
		st.mu.Unlock()
		return wire.ProtoErr(wire.CodeGap, fmt.Sprintf("output gap: got offset %d, expected %d", f.Offset, recv), false)
	}
	payload := f.Payload
	off := f.Offset
	if off < recv {
		skip := recv - off
		if skip >= uint64(len(payload)) {
			st.mu.Unlock()
			return nil
		}
		payload = payload[skip:]
		off = recv
	}
	end := off + uint64(len(payload))
	if end > authorized {
		st.mu.Unlock()
		return wire.ProtoErr(wire.CodeBadOffset, fmt.Sprintf("output DATA ends at %d beyond authorized window %d", end, authorized), false)
	}
	if st.exit != nil {
		final := st.exit.StdoutLength
		if f.Stream == wire.StreamStderr {
			final = st.exit.StderrLength
		}
		if end > final {
			st.mu.Unlock()
			return wire.ProtoErr(wire.CodeBadOffset, "output DATA exceeds terminal length", false)
		}
	}
	if end-st.deliveredOut > uint64(st.cfg.OutputCapacity) && f.Stream == wire.StreamStdout {
		st.mu.Unlock()
		return wire.ProtoErr(wire.CodeResource, "stdout queue would exceed capacity", false)
	}
	if end-st.deliveredErr > uint64(st.cfg.OutputCapacity) && f.Stream == wire.StreamStderr {
		st.mu.Unlock()
		return wire.ProtoErr(wire.CodeResource, "stderr queue would exceed capacity", false)
	}
	if f.Stream == wire.StreamStderr {
		a.recvErr = end
	} else {
		a.recvOut = end
	}
	q := a.qOut
	if f.Stream == wire.StreamStderr {
		q = a.qErr
	}
	st.mu.Unlock()

	if err := q.push(payload); err != nil {
		return wire.ProtoErr(wire.CodeResource, "output queue: "+err.Error(), false)
	}
	return nil
}

func (a *attempt) handleAck(off uint64) error {
	st := a.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if off > a.sentIn {
		return wire.ProtoErr(wire.CodeBadOffset, fmt.Sprintf("ACK %d exceeds sent %d", off, a.sentIn), false)
	}
	if off > st.inProduced {
		return wire.ProtoErr(wire.CodeBadOffset, fmt.Sprintf("ACK %d exceeds produced %d", off, st.inProduced), false)
	}
	if off <= st.inAccepted {
		return nil
	}
	if err := st.inLog.Ack(off); err != nil {
		return wire.ProtoErr(wire.CodeRetentionGap, err.Error(), false)
	}
	st.inAccepted = off
	st.cond.Broadcast()
	return nil
}

func (a *attempt) handleWindow(off uint64) error {
	st := a.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if off < a.stdinWindow {
		return nil
	}
	// A grant beyond what this client retains is harmless: the client can never
	// send more than it has retained, and the broker enforces its own limits on
	// DATA. Clamp instead of failing, because the broker may grant ahead of a
	// producer that has not filled its buffer yet.
	if limit := st.inProduced + uint64(st.cfg.InputCapacity); off > limit {
		off = limit
	}
	a.stdinWindow = off
	st.cond.Broadcast()
	return nil
}

func (a *attempt) handleFinAck(fa *wire.FinAck) error {
	st := a.st
	st.mu.Lock()
	defer st.mu.Unlock()
	switch fa.State {
	case "recorded":
		if fa.Length != st.inProduced {
			return wire.ProtoErr(wire.CodeFinConflict, "FIN_ACK length differs from produced input", false)
		}
		st.finRecorded = true
		st.finLength = fa.Length
	case "pipe_closed":
		if fa.Length != st.inProduced {
			return wire.ProtoErr(wire.CodeFinConflict, "FIN_ACK length differs from produced input", false)
		}
		// The broker closed the child's stdin pipe. That is not a recorded FIN:
		// a child that closed stdin and exited reports pipe_closed with
		// FinRecorded still false. Inferring finRecorded here made the next
		// attach compare an optimistic local true against the broker's honest
		// false and fail with fin_conflict. finRecorded is only set when the
		// broker says "recorded", or re-derived from READY.
		st.finLength = fa.Length
		st.stdinClosed = true
		st.stopInput = true
	case "failed":
		if fa.Length != 0 && fa.Length != st.inProduced {
			return wire.ProtoErr(wire.CodeFinConflict, "failed FIN_ACK length is inconsistent", false)
		}
		if fa.Length == st.inProduced {
			st.finLength = fa.Length
		}
		st.stdinClosed = true
		st.stdinFailure = fa.Error
		st.stopInput = true
	default:
		return wire.ProtoErr(wire.CodeBadState, "unknown FIN_ACK state "+fa.State, false)
	}
	st.cond.Broadcast()
	return nil
}

func (a *attempt) recordExit(x *wire.Exit) error {
	st := a.st
	st.mu.Lock()
	defer st.mu.Unlock()
	if x.State != "exited" && x.State != "failed" && x.State != "cancelled" && x.State != "expired" {
		return wire.ProtoErr(wire.CodeBadState, "unknown EXIT state "+x.State, false)
	}
	if x.StdoutLength < a.recvOut || x.StderrLength < a.recvErr {
		return wire.ProtoErr(wire.CodeBadState, "EXIT length is below already received output", false)
	}
	if x.Stdin.Accepted < st.inAccepted || x.Stdin.Accepted > st.inProduced {
		return wire.ProtoErr(wire.CodeBadState, "EXIT stdin accepted offset is inconsistent", false)
	}
	if st.finRecorded && !x.Stdin.FinRecorded {
		return wire.ProtoErr(wire.CodeBadState, "EXIT lost a recorded FIN", false)
	}
	return st.setExitLocked(x)
}

func (a *attempt) remoteError(f wire.Frame) error {
	var p wire.ErrorPayload
	if err := wire.DecodeJSON(f.Payload, &p); err != nil {
		return err
	}
	msg := p.Message
	if msg == "" {
		msg = "remote error"
	}
	switch p.Code {
	case wire.CodeClosed, wire.CodeStaleAttachment:
		a.st.mu.Lock()
		a.st.stdinClosed = true
		a.st.stopInput = true
		a.st.cond.Broadcast()
		a.st.mu.Unlock()
		return &transportError{err: &wire.ProtocolError{Code: p.Code, Message: msg, Retryable: true}}
	case wire.CodeUnknownOutcome, wire.CodeInstanceMismatch:
		return &Error{Code: p.Code, Message: msg, Unknown: true}
	case wire.CodeRetentionGap:
		return &Error{Code: p.Code, Message: msg}
	default:
		if p.Retryable {
			return &transportError{err: &wire.ProtocolError{Code: p.Code, Message: msg, Retryable: true}}
		}
		return &Error{Code: p.Code, Message: msg}
	}
}

func (a *attempt) maybeComplete() (bool, *Result, error) {
	st := a.st
	st.mu.Lock()
	ex := st.exit
	if ex == nil {
		st.mu.Unlock()
		return false, nil, nil
	}
	if a.recvOut > ex.StdoutLength || a.recvErr > ex.StderrLength {
		st.mu.Unlock()
		return true, nil, wire.ProtoErr(wire.CodeBadState, "received output exceeds terminal length", false)
	}
	if a.recvOut != ex.StdoutLength || a.recvErr != ex.StderrLength {
		st.mu.Unlock()
		return false, nil, nil
	}
	st.mu.Unlock()

	for {
		st.mu.Lock()
		done := st.deliveredOut == ex.StdoutLength && st.deliveredErr == ex.StderrLength
		sinkErr := st.sinkErr
		res := st.resultLocked()
		st.mu.Unlock()
		if sinkErr != nil {
			return true, &res, &Error{Code: wire.CodeInternal, Message: "output sink failed", Cause: sinkErr}
		}
		if done {
			if err := a.finalAcks(); err != nil {
				// All bytes were delivered locally. A failed final ACK affects
				// broker retention, not the truth of the result.
				a.setErr(err)
			}
			return true, &res, a.resultError(&res)
		}
		select {
		case <-a.progress:
		case <-a.done:
			return false, nil, &transportError{err: a.lastErr()}
		case <-a.ctx.Done():
			st.mu.Lock()
			res = st.resultLocked()
			st.mu.Unlock()
			cause := context.Cause(a.ctx)
			return true, &res, &Error{
				Code:    wire.CodeCancelled,
				Message: "cancelled while draining delivered output",
				Cause:   cause,
			}
		}
	}
}

func (a *attempt) finalAcks() error {
	st := a.st
	st.mu.Lock()
	out, errOut := st.deliveredOut, st.deliveredErr
	q := a.c.cfg.OutputCapacity
	st.mu.Unlock()
	return a.sendFrames(
		wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdout, Offset: out},
		wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStderr, Offset: errOut},
		wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdout, Offset: out + uint64(q)},
		wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStderr, Offset: errOut + uint64(q)},
	)
}

func (a *attempt) resultError(res *Result) error {
	st := a.st
	st.mu.Lock()
	sinkErr := st.sinkErr
	inputErr := st.inputErr
	st.mu.Unlock()
	cause := context.Cause(a.ctx)
	if sinkErr != nil {
		return &Error{Code: wire.CodeInternal, Message: "output sink failed", Cause: sinkErr}
	}
	if inputErr != nil {
		return &Error{Code: wire.CodeInternal, Message: "local input failed", Cause: inputErr}
	}
	if res.State == "exited" {
		if cause != nil && !errors.Is(cause, context.Canceled) {
			return &Error{Code: wire.CodeInternal, Message: "local failure during execution", Cause: cause}
		}
		return nil
	}
	if res.State == "cancelled" {
		if cause != nil {
			return &Error{Code: wire.CodeCancelled, Message: "execution cancelled: " + res.Reason, Cause: cause}
		}
		return &Error{Code: wire.CodeCancelled, Message: "execution cancelled: " + res.Reason}
	}
	if res.State == "expired" {
		return &Error{Code: wire.CodeUnknownOutcome, Message: "execution state expired", Unknown: true}
	}
	return &Error{Code: wire.CodeInternal, Message: "execution failed: " + res.Reason}
}

func (a *attempt) stdinLoop() {
	defer a.wg.Done()
	st := a.st
	scratch := make([]byte, wire.MaxDataPayload)
	for {
		st.mu.Lock()
		for {
			if a.closed() || st.stopInput || st.stdinClosed || st.finRecorded || st.inputErr != nil {
				st.mu.Unlock()
				return
			}
			sent := a.sentIn
			if sent < st.inProduced && sent < a.stdinWindow {
				n := st.inProduced - sent
				if n > uint64(len(scratch)) {
					n = uint64(len(scratch))
				}
				if n > a.stdinWindow-sent {
					n = a.stdinWindow - sent
				}
				base, end := st.inLog.Bounds()
				if sent < base || sent > end || sent+n > end {
					st.mu.Unlock()
					_ = a.sendErrorAndClose()
					return
				}
				if _, err := st.inLog.ReadAt(sent, scratch[:n]); err != nil {
					st.mu.Unlock()
					_ = a.sendErrorAndClose()
					return
				}
				offset := sent
				a.sentIn = sent + n
				payload := make([]byte, n)
				copy(payload, scratch[:n])
				st.mu.Unlock()
				if err := a.sendFrame(wire.Frame{Kind: wire.KindData, Stream: wire.StreamStdin, Offset: offset, Payload: payload}); err != nil {
					return
				}
				st.mu.Lock()
				continue
			}
			if st.finIntent && !a.finSent && st.inAccepted == st.inProduced && !st.finRecorded {
				offset := st.inProduced
				a.finSent = true
				st.mu.Unlock()
				if err := a.sendFrame(wire.Frame{Kind: wire.KindFin, Stream: wire.StreamStdin, Offset: offset}); err != nil {
					return
				}
				st.mu.Lock()
				continue
			}
			st.cond.Wait()
		}
	}
}

func (a *attempt) sendErrorAndClose() error {
	err := &Error{Code: wire.CodeInternal, Message: "stdin retention invariant failed"}
	a.setErr(err)
	a.close()
	return err
}

func (a *attempt) sinkLoop(stream uint8, q *byteQueue, dst io.Writer) {
	defer a.wg.Done()
	st := a.st
	name := "stdout"
	if stream == wire.StreamStderr {
		name = "stderr"
	}
	acks := newAckCoalescer(stream, a.c.cfg.OutputCapacity)
	var delivered uint64
	for {
		chunk, ok := q.pop()
		if !ok {
			// Flush the final cumulative grant so the broker can release the
			// replay bytes this attempt consumed.
			_ = acks.send(a, delivered)
			return
		}
		n, err := writeChunk(dst, chunk)
		if n > 0 {
			st.mu.Lock()
			if stream == wire.StreamStderr {
				st.deliveredErr += uint64(n)
				delivered = st.deliveredErr
				if delivered+uint64(st.cfg.OutputCapacity) > a.authorizedErr {
					a.authorizedErr = delivered + uint64(st.cfg.OutputCapacity)
				}
			} else {
				st.deliveredOut += uint64(n)
				delivered = st.deliveredOut
				if delivered+uint64(st.cfg.OutputCapacity) > a.authorizedOut {
					a.authorizedOut = delivered + uint64(st.cfg.OutputCapacity)
				}
			}
			bad := false
			if st.exit != nil {
				final := st.exit.StdoutLength
				if stream == wire.StreamStderr {
					final = st.exit.StderrLength
				}
				bad = delivered > final
			}
			st.mu.Unlock()
			if bad {
				badErr := fmt.Errorf("%s delivered beyond terminal length", name)
				st.mu.Lock()
				st.sinkErr = badErr
				st.mu.Unlock()
				a.setErr(badErr)
				a.signal()
				a.close()
				return
			}
			if acks.due(delivered) {
				_ = acks.send(a, delivered)
			}
			a.signal()
		}
		if err != nil {
			st.mu.Lock()
			st.sinkErr = fmt.Errorf("%s: %w", name, err)
			st.mu.Unlock()
			a.st.cancel(fmt.Errorf("%s sink: %w", name, err))
			a.signal()
			return
		}
	}
}

func (a *attempt) sendAckWindow(stream uint8, delivered uint64) error {
	return a.sendFrames(
		wire.Frame{Kind: wire.KindAck, Stream: stream, Offset: delivered},
		wire.Frame{Kind: wire.KindWindow, Stream: stream, Offset: delivered + uint64(a.c.cfg.OutputCapacity)},
	)
}

// ackCoalescer batches cumulative acknowledgements for one output stream.
//
// ACK and WINDOW carry absolute delivered offsets, so withholding them never
// loses information: the next grant supersedes the previous one. A smaller
// threshold than the receive window guarantees the broker always has credit
// ahead of what it has already sent, so coalescing cannot stall the stream.
type ackCoalescer struct {
	stream    uint8
	lastSent  uint64
	threshold uint64
}

func newAckCoalescer(stream uint8, capacity int) *ackCoalescer {
	t := uint64(capacity / 4)
	if t < 1 {
		t = 1
	}
	return &ackCoalescer{stream: stream, threshold: t}
}

func (c *ackCoalescer) due(delivered uint64) bool {
	return delivered > c.lastSent && delivered-c.lastSent >= c.threshold
}

func (c *ackCoalescer) send(a *attempt, delivered uint64) error {
	if delivered <= c.lastSent {
		return nil
	}
	if err := a.sendAckWindow(c.stream, delivered); err != nil {
		return err
	}
	c.lastSent = delivered
	return nil
}

func writeChunk(w io.Writer, p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return total, fmt.Errorf("writer returned invalid count %d", n)
		}
		total += n
		p = p[n:]
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrNoProgress
		}
	}
	return total, nil
}

func (a *attempt) keepAlive() {
	defer a.wg.Done()
	t := time.NewTicker(a.c.cfg.KeepAliveInterval)
	defer t.Stop()
	for {
		select {
		case <-a.done:
			return
		case <-t.C:
			st := a.st
			st.mu.Lock()
			out, errOut := st.deliveredOut, st.deliveredErr
			if out+uint64(st.cfg.OutputCapacity) > a.authorizedOut {
				a.authorizedOut = out + uint64(st.cfg.OutputCapacity)
			}
			if errOut+uint64(st.cfg.OutputCapacity) > a.authorizedErr {
				a.authorizedErr = errOut + uint64(st.cfg.OutputCapacity)
			}
			st.mu.Unlock()
			if err := a.sendFrame(wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdout, Offset: out}); err != nil {
				return
			}
			if err := a.sendFrame(wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStderr, Offset: errOut}); err != nil {
				return
			}
			if err := a.sendFrame(wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdout, Offset: out + uint64(a.c.cfg.OutputCapacity)}); err != nil {
				return
			}
			if err := a.sendFrame(wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStderr, Offset: errOut + uint64(a.c.cfg.OutputCapacity)}); err != nil {
				return
			}
		}
	}
}

func (a *attempt) watchCancel() {
	defer a.wg.Done()
	select {
	case <-a.done:
		return
	case <-a.ctx.Done():
	}
	cause := context.Cause(a.ctx)
	reason := "client cancelled"
	if cause != nil {
		reason = cause.Error()
	}
	if len(reason) > 300 {
		reason = reason[:300]
	}
	a.errMu.Lock()
	a.cancelSent = true
	a.errMu.Unlock()
	payload, _ := wire.EncodeJSON(wire.Cancel{Reason: reason})
	if err := a.sendFrame(wire.Frame{Kind: wire.KindCancel, Stream: wire.StreamControl, Payload: payload}); err != nil {
		return
	}
	t := time.AfterFunc(a.c.cfg.CancelWait, func() {
		a.errMu.Lock()
		a.cancelTimedOut = true
		a.errMu.Unlock()
		a.close()
	})
	a.errMu.Lock()
	a.cancelTimer = t
	a.errMu.Unlock()
}
