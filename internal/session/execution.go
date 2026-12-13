package session

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"time"

	"relayexec/internal/replay"
	"relayexec/internal/wire"
)

type State string

const (
	StateStarting  State = "starting"
	StateRunning   State = "running"
	StateExited    State = "exited"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
	StateExpired   State = "expired"
)

func (s State) Terminal() bool {
	return s == StateExited || s == StateFailed || s == StateCancelled || s == StateExpired
}

type inputState struct {
	log         *replay.Log
	accepted    uint64
	written     uint64
	finRecorded bool
	finLength   uint64
	// pending holds validated segments not yet written to the child pipe, in
	// acceptance order. Its total size is bounded by the same capacity check
	// that gates acceptance, so it cannot grow without limit.
	pending    [][]byte
	pipeClosed bool
	failure    string
	pipe       *os.File
}

type outputState struct {
	stream uint8
	log    *replay.Log
	eof    bool
	err    string
}

// Execution is the process owner. All mutable state is guarded by mu. Network
// writes and child pipe I/O never happen while mu is held.
type Execution struct {
	broker   *Broker
	cfg      Config
	id       string
	secret   string
	instance string
	spec     wire.Spec
	digest   string
	created  time.Time

	mu sync.Mutex
	// Three condition variables share mu but wake disjoint waiter sets. A single
	// broadcast woke the input writer, both output readers and every sender on
	// every event, which the execution trace showed as the dominant scheduler
	// cost. Each cond is broadcast only by state its own waiters test.
	cond    *sync.Cond
	inCond  *sync.Cond
	outCond *sync.Cond

	startOnce sync.Once

	state      State
	reason     string
	startCount int

	generation  uint64
	attach      *attachment
	detachTimer *time.Timer

	child        *exec.Cmd
	pid          int
	stdinFile    *os.File
	stdoutFile   *os.File
	stderrFile   *os.File
	childExited  bool
	waitErr      error
	exitCode     *int
	exitSignal   string
	drainTimer   *time.Timer
	execDeadline *time.Timer

	input           inputState
	stdout          outputState
	stderr          outputState
	outputComplete  bool
	cancelRequested bool
	cancelReason    string
	terminalAt      time.Time
	retentionTimer  *time.Timer
	retired         bool
}

func newExecution(b *Broker, spec wire.Spec, id, secret string) (*Execution, error) {
	inLog, err := replay.New(b.cfg.InputCapacity)
	if err != nil {
		return nil, err
	}
	outLog, err := replay.New(b.cfg.OutputCapacity)
	if err != nil {
		return nil, err
	}
	errLog, err := replay.New(b.cfg.OutputCapacity)
	if err != nil {
		return nil, err
	}
	e := &Execution{
		broker:   b,
		cfg:      b.cfg,
		id:       id,
		secret:   secret,
		instance: b.instance,
		spec:     spec,
		digest:   spec.Digest(),
		created:  time.Now(),
		state:    StateStarting,
		input:    inputState{log: inLog},
		stdout:   outputState{stream: wire.StreamStdout, log: outLog},
		stderr:   outputState{stream: wire.StreamStderr, log: errLog},
	}
	e.cond = sync.NewCond(&e.mu)
	e.inCond = sync.NewCond(&e.mu)
	e.outCond = sync.NewCond(&e.mu)
	return e, nil
}

// wakeAllLocked wakes every waiter. Lifecycle and terminal transitions are rare
// and can change several predicates at once, so they broadcast all three groups.
func (e *Execution) wakeAllLocked() {
	e.cond.Broadcast()
	if e.inCond != nil {
		e.inCond.Broadcast()
	}
	if e.outCond != nil {
		e.outCond.Broadcast()
	}
}

// wakeInputLocked wakes only the stdin pipe writer, whose predicate is pending
// input, a recorded FIN or a closed pipe.
func (e *Execution) wakeInputLocked() {
	if e.inCond != nil {
		e.inCond.Broadcast()
		return
	}
	e.cond.Broadcast()
}

// wakeOutputLocked wakes only output readers waiting for replay capacity and
// senders waiting for produced bytes or a wider window.
func (e *Execution) wakeOutputLocked() {
	if e.outCond != nil {
		e.outCond.Broadcast()
		return
	}
	e.cond.Broadcast()
}

func (e *Execution) ID() string { return e.id }

func (e *Execution) start() {
	e.mu.Lock()
	e.startCount = 1
	e.mu.Unlock()

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		e.failStart(fmt.Errorf("create stdin pipe: %w", err))
		return
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		stdinR.Close()
		stdinW.Close()
		e.failStart(fmt.Errorf("create stdout pipe: %w", err))
		return
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		stdinR.Close()
		stdinW.Close()
		stdoutR.Close()
		stdoutW.Close()
		e.failStart(fmt.Errorf("create stderr pipe: %w", err))
		return
	}

	// Either an OS child or a process-free endpoint drives the same pipes.
	var cmd *exec.Cmd
	var ep Endpoint
	if e.cfg.Endpoint != nil {
		ep = e.cfg.Endpoint(e.spec)
		if ep == nil {
			stdinR.Close()
			stdinW.Close()
			stdoutR.Close()
			stdoutW.Close()
			stderrR.Close()
			stderrW.Close()
			e.failStart(fmt.Errorf("endpoint factory returned nil"))
			return
		}
	} else {
		cmd = exec.Command(e.spec.Argv[0], e.spec.Argv[1:]...)
		cmd.Dir = e.spec.Cwd
		cmd.Stdin = stdinR
		cmd.Stdout = stdoutW
		cmd.Stderr = stderrW
		cmd.Env = os.Environ()
		configureProcessGroup(cmd)

		if err := cmd.Start(); err != nil {
			stdinR.Close()
			stdinW.Close()
			stdoutR.Close()
			stdoutW.Close()
			stderrR.Close()
			stderrW.Close()
			e.failStart(fmt.Errorf("start child: %w", err))
			return
		}
		// Parent copies of the child's ends are closed immediately. Wait does not
		// own these descriptors, so output can be drained after the child exits.
		_ = stdinR.Close()
		_ = stdoutW.Close()
		_ = stderrW.Close()
	}

	e.mu.Lock()
	e.child = cmd
	if cmd != nil {
		e.pid = cmd.Process.Pid
	}
	e.stdinFile = stdinW
	e.stdoutFile = stdoutR
	e.stderrFile = stderrR
	e.input.pipe = stdinW
	e.state = StateRunning
	cancelled := e.cancelRequested
	e.mu.Unlock()
	if cmd != nil {
		e.cfg.Logger.Printf("exec %s: child started pid=%d", e.id, cmd.Process.Pid)
	} else {
		e.cfg.Logger.Printf("exec %s: synthetic endpoint started (no child process)", e.id)
	}
	e.wakeAllLocked()

	if cmd != nil {
		go e.waitChild(cmd)
	} else {
		go e.waitEndpoint(ep, stdinR, stdoutW, stderrW)
	}
	go e.inputWriter()
	go e.outputReader(&e.stdout, stdoutR)
	go e.outputReader(&e.stderr, stderrR)

	if e.cfg.ExecutionDeadline > 0 {
		e.mu.Lock()
		e.execDeadline = time.AfterFunc(e.cfg.ExecutionDeadline, func() {
			e.requestCancel("execution deadline", false)
		})
		e.mu.Unlock()
	}
	if cancelled && cmd != nil {
		_ = killProcessGroup(cmd.Process.Pid)
	}
}

// waitEndpoint is the process-free counterpart of waitChild. It closes the child
// ends of the pipes, which is what makes the pumps observe EOF, and then applies
// exactly the same terminal transition a real child exit would.
func (e *Execution) waitEndpoint(ep Endpoint, stdinR, stdoutW, stderrW *os.File) {
	err := ep.Run(stdinR, stdoutW, stderrW)
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()

	e.mu.Lock()
	e.childExited = true
	e.waitErr = err
	if err != nil {
		code := 1
		e.exitCode = &code
	}
	alreadyTerminal := e.state.Terminal()
	e.mu.Unlock()

	e.cfg.Logger.Printf("exec %s: synthetic endpoint finished err=%v", e.id, err)
	if !alreadyTerminal {
		e.closeStdin("endpoint exited")
		e.armDrainLocked()
		e.maybeTerminal()
	}
}

func (e *Execution) failStart(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state.Terminal() {
		return
	}
	e.state = StateFailed
	e.reason = err.Error()
	e.terminalAt = time.Now()
	e.input.failure = "start failed"
	e.armRetentionLocked()
	e.wakeAllLocked()
	e.cfg.Logger.Printf("exec %s: %v", e.id, err)
}

func (e *Execution) waitChild(cmd *exec.Cmd) {
	err := cmd.Wait()
	code, sig := processStatus(cmd.ProcessState)

	e.mu.Lock()
	e.childExited = true
	e.waitErr = err
	e.exitCode = code
	e.exitSignal = sig
	alreadyTerminal := e.state.Terminal()
	e.mu.Unlock()

	e.cfg.Logger.Printf("exec %s: child exited code=%v signal=%q err=%v", e.id, code, sig, err)
	if !alreadyTerminal {
		e.closeStdin("child exited")
		e.armDrainLocked()
		e.maybeTerminal()
	}
}

func (e *Execution) armDrainLocked() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state.Terminal() || e.drainTimer != nil {
		return
	}
	if e.stdout.eof && e.stderr.eof {
		return
	}
	d := e.cfg.DrainDeadline
	if d <= 0 {
		return
	}
	e.drainTimer = time.AfterFunc(d, e.forceDrain)
}

// refreshDrain extends the drain deadline while the client is still consuming
// output.
//
// The deadline exists to bound waiting for a stalled consumer, not to bound total
// drain time. Under admission queueing a healthy stream can legitimately take
// longer than one fixed interval, and failing it discarded output the client was
// still reading. An acknowledged offset is proof of progress, so only silence
// consumes the deadline.
func (e *Execution) refreshDrain() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.drainTimer == nil || e.state.Terminal() {
		return
	}
	if e.stdout.eof && e.stderr.eof {
		return
	}
	d := e.cfg.DrainDeadline
	if d <= 0 {
		return
	}
	e.drainTimer.Stop()
	e.drainTimer = time.AfterFunc(d, e.forceDrain)
}

func (e *Execution) forceDrain() {
	e.mu.Lock()
	if e.state.Terminal() {
		e.mu.Unlock()
		return
	}
	var closeOut, closeErr *os.File
	if !e.stdout.eof {
		e.stdout.eof = true
		e.stdout.err = "output drain deadline"
		closeOut = e.stdoutFile
	}
	if !e.stderr.eof {
		e.stderr.eof = true
		e.stderr.err = "output drain deadline"
		closeErr = e.stderrFile
	}
	e.mu.Unlock()
	if closeOut != nil {
		_ = closeOut.Close()
	}
	if closeErr != nil {
		_ = closeErr.Close()
	}
	e.wakeAllLocked()
	e.maybeTerminal()
}

func (e *Execution) armRetentionLocked() {
	if e.cfg.RetentionTTL <= 0 || e.retentionTimer != nil {
		return
	}
	e.retentionTimer = time.AfterFunc(e.cfg.RetentionTTL, func() {
		e.broker.reg.expire(e)
	})
}

func (e *Execution) maybeTerminal() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.maybeTerminalLocked()
}

func (e *Execution) maybeTerminalLocked() {
	if e.state.Terminal() {
		return
	}
	if e.state == StateStarting {
		return
	}
	if !e.childExited || !e.stdout.eof || !e.stderr.eof {
		return
	}
	state := StateExited
	reason := ""
	if e.cancelRequested {
		state = StateCancelled
		reason = e.cancelReason
	}
	if e.stdout.err != "" || e.stderr.err != "" {
		state = StateFailed
		if reason == "" {
			reason = "output drain: " + firstNonEmpty(e.stdout.err, e.stderr.err)
		}
	}
	e.state = state
	e.reason = reason
	e.outputComplete = e.stdout.err == "" && e.stderr.err == ""
	e.terminalAt = time.Now()
	e.armRetentionLocked()
	e.wakeAllLocked()
	e.cfg.Logger.Printf("exec %s: terminal state=%s reason=%q output_complete=%v", e.id, state, reason, e.outputComplete)
}

func (e *Execution) closeStdin(reason string) {
	e.mu.Lock()
	if e.input.pipeClosed {
		e.mu.Unlock()
		return
	}
	e.input.pipeClosed = true
	if e.input.failure == "" && reason != "" {
		switch {
		case e.cancelRequested:
			e.input.failure = "cancelled: " + e.cancelReason
		case !e.input.finRecorded:
			e.input.failure = reason
		case e.input.written < e.input.finLength:
			e.input.failure = fmt.Sprintf("%s after %d of %d input bytes", reason, e.input.written, e.input.finLength)
		}
	}
	pipe := e.input.pipe
	finRecorded := e.input.finRecorded
	finLen := e.input.finLength
	failure := e.input.failure
	e.mu.Unlock()

	if pipe != nil {
		_ = pipe.Close()
	}
	e.wakeAllLocked()
	e.sendToCurrent(0, wire.Frame{Kind: wire.KindFinAck, Stream: wire.StreamStdin, Payload: mustJSON(wire.FinAck{
		Length: finLen,
		State:  finAckState(finRecorded, failure),
		Error:  failure,
	})})
}

func finAckState(recorded bool, failure string) string {
	if failure != "" {
		return "failed"
	}
	if recorded {
		return "pipe_closed"
	}
	return "recorded"
}

func (e *Execution) inputWriter() {
	for {
		e.mu.Lock()
		for {
			if e.input.pipeClosed {
				e.mu.Unlock()
				return
			}
			if len(e.input.pending) > 0 {
				break
			}
			if e.input.finRecorded && e.input.written >= e.input.finLength {
				pipe := e.input.pipe
				e.input.pipeClosed = true
				e.input.pending = nil
				e.mu.Unlock()
				if pipe != nil {
					_ = pipe.Close()
				}
				e.sendToCurrent(0, wire.Frame{Kind: wire.KindFinAck, Stream: wire.StreamStdin, Payload: mustJSON(wire.FinAck{
					Length: e.input.finLength,
					State:  "pipe_closed",
				})})
				e.wakeAllLocked()
				return
			}
			e.inCond.Wait()
		}
		// The accepted segment is written straight to the pipe. It is the same
		// slice the replay log copied on acceptance, so the old ReadAt scratch
		// copy is gone; the log keeps its own copy for resume.
		seg := e.input.pending[0]
		pipe := e.input.pipe
		e.mu.Unlock()

		if pipe == nil {
			e.closeStdin("stdin pipe unavailable")
			return
		}
		nw, werr := pipe.Write(seg)

		e.mu.Lock()
		if nw > 0 {
			e.input.written += uint64(nw)
			_ = e.input.log.Ack(e.input.written)
			// A partial write leaves the remainder at the head of the queue so
			// progress always advances by the bytes the pipe actually took.
			if nw >= len(seg) {
				if len(e.input.pending) > 0 {
					e.input.pending[0] = nil
					e.input.pending = e.input.pending[1:]
					if len(e.input.pending) == 0 {
						// Drop the drained slice so a long transfer never retains a
						// backing array holding stale segment references.
						e.input.pending = nil
					}
				}
			} else {
				e.input.pending[0] = seg[nw:]
			}
		}
		if werr != nil {
			e.input.failure = fmt.Sprintf("stdin pipe write after %d bytes: %v", e.input.written, werr)
			e.input.pipeClosed = true
			e.input.pending = nil
		}
		finLen := e.input.finLength
		finRecorded := e.input.finRecorded
		nowClosed := e.input.pipeClosed
		e.wakeInputLocked()
		e.mu.Unlock()

		if nw > 0 {
			e.sendToCurrent(0, e.windowFrame())
		}
		if werr != nil {
			if pipe != nil {
				_ = pipe.Close()
			}
			e.sendToCurrent(0, wire.Frame{Kind: wire.KindFinAck, Stream: wire.StreamStdin, Payload: mustJSON(wire.FinAck{
				Length: finLen,
				State:  "failed",
				Error:  werr.Error(),
			})})
			e.cfg.Logger.Printf("exec %s: stdin write: %v (recorded=%v closed=%v)", e.id, werr, finRecorded, nowClosed)
			return
		}
	}
}

func (e *Execution) outputReader(out *outputState, file *os.File) {
	scratch := make([]byte, wire.MaxDataPayload)
	for {
		e.mu.Lock()
		if out.eof {
			e.mu.Unlock()
			return
		}
		avail := out.log.Available()
		if avail == 0 {
			// Waiting for capacity, which only an output ACK can free.
			e.outCond.Wait()
			e.mu.Unlock()
			continue
		}
		n := avail
		if n > len(scratch) {
			n = len(scratch)
		}
		e.mu.Unlock()

		nr, err := file.Read(scratch[:n])
		if nr > 0 {
			e.mu.Lock()
			if out.eof {
				// forceDrain took the coherent cursor while this read was in
				// flight. These bytes are deliberately discarded and exit will
				// report OutputComplete=false.
				e.mu.Unlock()
				return
			}
			if aerr := out.log.Append(scratch[:nr]); aerr != nil {
				out.err = "internal output append: " + aerr.Error()
				out.eof = true
				e.mu.Unlock()
				e.outCond.Broadcast()
				e.maybeTerminal()
				return
			}
			e.mu.Unlock()
			e.outCond.Broadcast()
		}
		if err != nil {
			e.mu.Lock()
			if !out.eof {
				out.eof = true
				if !errors.Is(err, io.EOF) {
					out.err = err.Error()
				}
			}
			e.mu.Unlock()
			e.outCond.Broadcast()
			e.maybeTerminal()
			return
		}
		if nr == 0 {
			// A zero-byte read with no error is legal but should not busy-loop.
			e.mu.Lock()
			e.outCond.Wait()
			e.mu.Unlock()
		}
	}
}

func (e *Execution) readyLocked(gen uint64) wire.Ready {
	ob, oe := e.stdout.log.Bounds()
	eb, ee := e.stderr.log.Bounds()
	r := wire.Ready{
		Instance:   e.instance,
		Execution:  e.id,
		Generation: gen,
		State:      string(e.state),
		Stdin:      e.stdinStateLocked(),
		Stdout:     wire.StreamState{Base: ob, End: oe},
		Stderr:     wire.StreamState{Base: eb, End: ee},
		StartCount: e.startCount,
	}
	if e.state.Terminal() {
		x := e.exitStateLocked()
		r.Exit = &x
	}
	return r
}

func (e *Execution) stdinStateLocked() wire.StdinState {
	return wire.StdinState{
		Accepted:    e.input.accepted,
		Written:     e.input.written,
		FinRecorded: e.input.finRecorded,
		FinLength:   e.input.finLength,
		PipeClosed:  e.input.pipeClosed,
		Failure:     e.input.failure,
	}
}

func (e *Execution) exitStateLocked() wire.ExitState {
	ol := e.stdout.log
	el := e.stderr.log
	_, oe := ol.Bounds()
	_, ee := el.Bounds()
	return wire.ExitState{
		Code:           e.exitCode,
		Signal:         e.exitSignal,
		StdoutLength:   oe,
		StderrLength:   ee,
		OutputComplete: e.outputComplete,
		Reason:         e.reason,
		Stdin:          e.stdinStateLocked(),
	}
}

func (e *Execution) exitFrameLocked() wire.Frame {
	x := e.exitStateLocked()
	payload := mustJSON(wire.Exit{
		State:          string(e.state),
		Code:           x.Code,
		Signal:         x.Signal,
		StdoutLength:   x.StdoutLength,
		StderrLength:   x.StderrLength,
		OutputComplete: x.OutputComplete,
		Reason:         x.Reason,
		Stdin:          x.Stdin,
	})
	return wire.Frame{Kind: wire.KindExit, Stream: wire.StreamControl, Payload: payload}
}

func (e *Execution) windowValueLocked() uint64 {
	w := e.input.written + uint64(e.cfg.InputCapacity)
	if e.input.finRecorded && w > e.input.finLength {
		w = e.input.finLength
	}
	return w
}

func (e *Execution) windowFrame() wire.Frame {
	e.mu.Lock()
	w := e.windowValueLocked()
	e.mu.Unlock()
	return wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdin, Offset: w}
}

func (e *Execution) sendToCurrent(gen uint64, f wire.Frame) {
	e.mu.Lock()
	var a *attachment
	if e.attach != nil && (gen == 0 || e.generation == gen) {
		a = e.attach
	}
	e.mu.Unlock()
	if a != nil {
		_ = a.sendControl(f)
	}
}

func (e *Execution) requestCancel(reason string, fromClient bool) {
	e.mu.Lock()
	if e.state.Terminal() {
		e.mu.Unlock()
		return
	}
	if !e.cancelRequested {
		e.cancelRequested = true
		e.cancelReason = reason
	}
	pid := e.pid
	e.mu.Unlock()

	e.cfg.Logger.Printf("exec %s: cancel requested reason=%q client=%v", e.id, reason, fromClient)
	if pid > 0 {
		if err := killProcessGroup(pid); err != nil {
			e.cfg.Logger.Printf("exec %s: kill process group: %v", e.id, err)
		}
	}
	e.closeStdin("cancelled: " + reason)
	e.wakeAllLocked()
}

func (e *Execution) graceExpired(gen uint64) {
	e.mu.Lock()
	if e.attach != nil || e.generation != gen || e.state.Terminal() {
		e.mu.Unlock()
		return
	}
	e.cancelRequested = true
	e.cancelReason = "reconnect grace expired"
	pid := e.pid
	e.mu.Unlock()

	e.cfg.Logger.Printf("exec %s: reconnect grace expired", e.id)
	if pid > 0 {
		_ = killProcessGroup(pid)
	}
	e.closeStdin("reconnect grace expired")
	e.wakeAllLocked()
}

func (e *Execution) attachConn(conn net.Conn, deliveredOut, deliveredErr uint64) (*attachment, error) {
	return e.attachWith(func(gen uint64) *attachment {
		return &attachment{
			exec: e,
			sink: newConnSink(conn, e.cfg.WriteTimeout),
			src:  &connSource{conn: conn, idle: e.cfg.IdleTimeout},
			gen:  gen,
			done: make(chan struct{}),
		}
	}, deliveredOut, deliveredErr)
}

// attachWith is the single attach sequence. mk supplies the transport pair;
// generation fencing, cursor seeding, replay bounds, READY and WINDOW live here
// so the sequence has exactly one implementation.
func (e *Execution) attachWith(mk func(gen uint64) *attachment, deliveredOut, deliveredErr uint64) (*attachment, error) {
	e.mu.Lock()
	if e.state == StateExpired {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeUnknownOutcome, "execution expired", false)
	}
	ob, oe := e.stdout.log.Bounds()
	eb, ee := e.stderr.log.Bounds()
	if deliveredOut < ob || deliveredOut > oe {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeRetentionGap, fmt.Sprintf("stdout cursor %d outside retained %d..%d", deliveredOut, ob, oe), false)
	}
	if deliveredErr < eb || deliveredErr > ee {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeRetentionGap, fmt.Sprintf("stderr cursor %d outside retained %d..%d", deliveredErr, eb, ee), false)
	}
	old := e.attach
	e.generation++
	gen := e.generation
	a := mk(gen)
	a.sentStdout = deliveredOut
	a.sentStderr = deliveredErr
	a.winStdout = deliveredOut
	a.winStderr = deliveredErr
	e.attach = a
	if e.detachTimer != nil {
		e.detachTimer.Stop()
		e.detachTimer = nil
	}
	ready := e.readyLocked(gen)
	window := wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdin, Offset: e.windowValueLocked()}
	e.mu.Unlock()

	if old != nil {
		old.close()
	}
	if err := a.sendControl(wire.Frame{Kind: wire.KindReady, Stream: wire.StreamControl, Payload: mustJSON(ready)}); err != nil {
		e.detach(a)
		return nil, err
	}
	if err := a.sendControl(window); err != nil {
		e.detach(a)
		return nil, err
	}
	e.wakeAllLocked()
	go e.readLoop(a)
	go e.outputPump(a)
	go e.keepAlive(a)
	return a, nil
}

func (e *Execution) detach(a *attachment) {
	e.mu.Lock()
	if e.attach == a {
		e.attach = nil
		if !e.state.Terminal() && e.cfg.ReconnectGrace >= 0 {
			gen := e.generation
			e.detachTimer = time.AfterFunc(e.cfg.ReconnectGrace, func() { e.graceExpired(gen) })
		}
	}
	e.mu.Unlock()
	a.close()
	e.wakeAllLocked()
}

func (e *Execution) readLoop(a *attachment) {
	defer e.detach(a)
	for {
		f, err := a.src.Next()
		if err != nil {
			if !errors.Is(err, wire.ErrIncompleteFrame) {
				e.cfg.Logger.Printf("exec %s: read frame: %v", e.id, err)
			}
			return
		}
		resp, err := e.handleFrame(a, f)
		if resp != nil {
			_ = a.sendControl(*resp)
		}
		if err != nil {
			var pe *wire.ProtocolError
			if errors.As(err, &pe) {
				_ = a.sendControl(wire.ErrorFrame(pe.Code, pe.Message, pe.Retryable))
			}
			return
		}
	}
}

func (e *Execution) handleFrame(a *attachment, f wire.Frame) (*wire.Frame, error) {
	switch f.Kind {
	case wire.KindData:
		if f.Stream != wire.StreamStdin {
			return nil, wire.ProtoErr(wire.CodeBadStream, "client DATA must use stdin", false)
		}
		return e.acceptData(a, f)
	case wire.KindFin:
		return e.recordFin(a, f.Offset)
	case wire.KindAck:
		if f.Stream != wire.StreamStdout && f.Stream != wire.StreamStderr {
			return nil, wire.ProtoErr(wire.CodeBadStream, "client ACK must use stdout or stderr", false)
		}
		if err := e.ackOutput(a, f.Stream, f.Offset); err != nil {
			return nil, err
		}
		e.refreshDrain()
		return nil, nil
	case wire.KindWindow:
		if f.Stream != wire.StreamStdout && f.Stream != wire.StreamStderr {
			return nil, wire.ProtoErr(wire.CodeBadStream, "client WINDOW must use stdout or stderr", false)
		}
		return nil, e.setWindow(a, f.Stream, f.Offset)
	case wire.KindCancel:
		var c wire.Cancel
		if err := wire.DecodeJSON(f.Payload, &c); err != nil {
			return nil, err
		}
		e.requestCancel(c.Reason, true)
		payload := mustJSON(wire.CancelAck{State: "cancelling"})
		return &wire.Frame{Kind: wire.KindCancelAck, Stream: wire.StreamControl, Payload: payload}, nil
	case wire.KindError:
		return nil, wire.ProtoErr(wire.CodeBadState, "client sent ERROR after attach", false)
	default:
		return nil, wire.ProtoErr(wire.CodeBadState, fmt.Sprintf("client frame %s is not valid after attach", f.Kind), false)
	}
}

func (e *Execution) currentLocked(a *attachment) bool {
	return e.attach == a && e.generation == a.gen
}

func (e *Execution) acceptData(a *attachment, f wire.Frame) (*wire.Frame, error) {
	end := f.Offset + uint64(len(f.Payload))
	e.mu.Lock()
	if !e.currentLocked(a) {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeStaleAttachment, "stale attachment", false)
	}
	accepted := e.input.accepted
	if e.input.finRecorded && end > e.input.finLength {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeFinConflict, "DATA beyond recorded FIN", false)
	}
	if end <= accepted {
		frame := wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdin, Offset: accepted}
		e.mu.Unlock()
		return &frame, nil
	}
	payload := f.Payload
	start := f.Offset
	if start < accepted {
		skip := accepted - start
		if skip >= uint64(len(payload)) {
			frame := wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdin, Offset: accepted}
			e.mu.Unlock()
			return &frame, nil
		}
		payload = payload[skip:]
		start = accepted
	}
	if start != accepted {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeGap, fmt.Sprintf("stdin gap at %d, accepted %d", start, accepted), false)
	}
	if e.state.Terminal() || e.input.pipeClosed {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeClosed, "stdin is closed", false)
	}
	if len(payload) > e.input.log.Available() {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeResource, "stdin capacity exhausted", true)
	}
	if err := e.input.log.Append(payload); err != nil {
		e.mu.Unlock()
		return nil, wire.ProtoErr(wire.CodeInternal, "stdin append: "+err.Error(), false)
	}
	e.input.accepted += uint64(len(payload))
	accepted = e.input.accepted
	// Hand the validated segment to the pipe writer. The slice is the decoder's
	// fresh allocation and is never mutated, so the writer can own it while the
	// replay log keeps its independent copy for resume. Total queued bytes stay
	// bounded by the same capacity check that gated this append.
	e.input.pending = append(e.input.pending, payload)
	e.wakeInputLocked()
	e.mu.Unlock()
	return &wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdin, Offset: accepted}, nil
}

func (e *Execution) recordFin(a *attachment, final uint64) (*wire.Frame, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.currentLocked(a) {
		return nil, wire.ProtoErr(wire.CodeStaleAttachment, "stale attachment", false)
	}
	if e.input.finRecorded {
		if final != e.input.finLength {
			return nil, wire.ProtoErr(wire.CodeFinConflict, fmt.Sprintf("FIN %d conflicts with recorded %d", final, e.input.finLength), false)
		}
	} else {
		if final < e.input.accepted {
			return nil, wire.ProtoErr(wire.CodeFinConflict, fmt.Sprintf("FIN %d below accepted %d", final, e.input.accepted), false)
		}
		if final > e.input.accepted {
			return nil, wire.ProtoErr(wire.CodeGap, fmt.Sprintf("FIN %d ahead of accepted %d", final, e.input.accepted), false)
		}
		e.input.finRecorded = true
		e.input.finLength = final
		e.wakeAllLocked()
	}
	state := "recorded"
	if e.input.pipeClosed {
		state = "pipe_closed"
	}
	payload := mustJSON(wire.FinAck{Length: e.input.finLength, State: state, Error: e.input.failure})
	return &wire.Frame{Kind: wire.KindFinAck, Stream: wire.StreamStdin, Payload: payload}, nil
}

func (e *Execution) ackOutput(a *attachment, stream uint8, off uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.currentLocked(a) {
		return wire.ProtoErr(wire.CodeStaleAttachment, "stale attachment", false)
	}
	out := &e.stdout
	if stream == wire.StreamStderr {
		out = &e.stderr
	}
	base, end := out.log.Bounds()
	if off > end {
		return wire.ProtoErr(wire.CodeRetentionGap, fmt.Sprintf("ACK %d ahead of produced %d", off, end), false)
	}
	if off < base {
		return nil // already acknowledged
	}
	sent := a.sentStdout
	if stream == wire.StreamStderr {
		sent = a.sentStderr
	}
	if off > sent {
		return wire.ProtoErr(wire.CodeBadOffset, fmt.Sprintf("ACK %d ahead of sent %d", off, sent), false)
	}
	if err := out.log.Ack(off); err != nil {
		return wire.ProtoErr(wire.CodeRetentionGap, err.Error(), false)
	}
	e.wakeAllLocked()
	return nil
}

func (e *Execution) setWindow(a *attachment, stream uint8, off uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.currentLocked(a) {
		return wire.ProtoErr(wire.CodeStaleAttachment, "stale attachment", false)
	}
	out := &e.stdout
	prev := a.winStdout
	sent := a.sentStdout
	if stream == wire.StreamStderr {
		out = &e.stderr
		prev = a.winStderr
		sent = a.sentStderr
	}
	_, end := out.log.Bounds()
	// A grant below an earlier grant or below bytes already sent is not a
	// protocol violation: credit is recomputed by the client from its delivered
	// count, so a burst can legitimately make the next grant smaller. Clamping
	// keeps the stream bounded without stalling it, and never authorizes more
	// than the broker has already sent or previously allowed.
	if off < sent {
		off = sent
	}
	if off < prev {
		off = prev
	}
	if off > end+e.cfg.MaxWindowAhead {
		return wire.ProtoErr(wire.CodeBadOffset, "output window is unreasonably far ahead", false)
	}
	if stream == wire.StreamStderr {
		a.winStderr = off
	} else {
		a.winStdout = off
	}
	e.wakeAllLocked()
	return nil
}

func (e *Execution) keepAlive(a *attachment) {
	t := time.NewTicker(e.cfg.KeepAliveInterval)
	defer t.Stop()
	for {
		select {
		case <-a.done:
			return
		case <-t.C:
			e.mu.Lock()
			if !e.currentLocked(a) {
				e.mu.Unlock()
				return
			}
			ack := wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdin, Offset: e.input.accepted}
			f := wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdin, Offset: e.windowValueLocked()}
			e.mu.Unlock()
			// Repeat the cumulative ACK as well as credit. A lost ACK must not
			// permanently pin the client's retention log.
			if err := a.sendControl(ack); err != nil {
				return
			}
			if err := a.sendControl(f); err != nil {
				return
			}
		}
	}
}

// wake broadcasts the execution condition so pump goroutines re-check state
// after an asynchronous transport event such as a writer failure.
func (e *Execution) wake() {
	e.mu.Lock()
	e.wakeAllLocked()
	e.mu.Unlock()
}

func (e *Execution) outputPump(a *attachment) {
	defer a.close()
	nextOut := true
	lingerArmed := false
	// One reusable timer per pump goroutine: the coalescing wait must not
	// allocate on the hot path.
	coalesce := time.NewTimer(time.Hour)
	coalesce.Stop()
	defer coalesce.Stop()
	var lastCoalesceOff uint64
	for {
		e.mu.Lock()
		if a.closed() {
			e.mu.Unlock()
			return
		}
		if !a.exitSent && e.state.Terminal() {
			a.exitSent = true
			f := e.exitFrameLocked()
			e.mu.Unlock()
			if err := a.sendControl(f); err != nil {
				return
			}
			continue
		}

		stream, off, have := e.nextOutputLocked(a, nextOut)
		if have {
			log := e.stdout.log
			if stream == wire.StreamStderr {
				log = e.stderr.log
			}
			limit := a.winStdout
			if stream == wire.StreamStderr {
				limit = a.winStderr
			}
			if off > limit {
				e.mu.Unlock()
				a.close()
				return
			}
			n := limit - off
			_, end := log.Bounds()
			if n > end-off {
				n = end - off
			}
			if n > wire.MaxDataPayload {
				n = wire.MaxDataPayload
			}
			// A child pipe splits large writes across scheduling slices, so a
			// naive pump emits a ~550-byte DATA frame per read. Briefly gather
			// more before framing. Each offset waits at most once, so a stream
			// that genuinely has nothing more to give is never delayed twice and
			// small-output sessions still make progress.
			if int(n) < e.cfg.CoalesceBytes && e.cfg.CoalesceDelay > 0 &&
				!e.state.Terminal() && off != lastCoalesceOff {
				lastCoalesceOff = off
				e.mu.Unlock()
				coalesce.Reset(e.cfg.CoalesceDelay)
				select {
				case <-coalesce.C:
				case <-a.done:
					return
				}
				continue
			}
			// Read the replay bytes straight into the frame buffer that will be
			// written, so the payload is copied once instead of twice. The prefix
			// room keeps the frame identical on a dedicated connection (room 0)
			// and on a multiplexed lane (room 8), without a second code path.
			room := a.sink.HeaderRoom()
			buf := acquireFrame(room + wire.HeaderSize + int(n))
			if room > 0 {
				a.sink.FillPrefix(buf[:room])
			}
			got, err := log.ReadAt(off, buf[room+wire.HeaderSize:])
			if err != nil || got == 0 {
				releaseFrame(buf)
				e.mu.Unlock()
				a.close()
				return
			}
			buf = buf[:room+wire.HeaderSize+got]
			if herr := wire.PutHeader(buf[room:], wire.KindData, stream, off, got); herr != nil {
				releaseFrame(buf)
				e.mu.Unlock()
				a.close()
				return
			}
			if stream == wire.StreamStderr {
				a.sentStderr = off + uint64(got)
			} else {
				a.sentStdout = off + uint64(got)
			}
			e.mu.Unlock()
			// Enqueue only: the attachment's single writer goroutine performs the
			// socket write and batches adjacent frames into one syscall.
			if err := a.sink.Submit(buf); err != nil {
				return
			}
			nextOut = !nextOut
			continue
		}

		if e.state.Terminal() && a.exitSent && !lingerArmed {
			ob, oe := e.stdout.log.Bounds()
			eb, ee := e.stderr.log.Bounds()
			if a.sentStdout >= oe && a.sentStderr >= ee && ob == oe && eb == ee {
				lingerArmed = true
				d := e.cfg.TerminalLinger
				time.AfterFunc(d, func() {
					e.mu.Lock()
					current := e.attach == a && !a.closed()
					e.mu.Unlock()
					if current {
						// Flush the queued EXIT frame before tearing down.
						a.gracefulClose(e.cfg.WriteTimeout)
					}
				})
			}
		}
		// Sender waits for produced bytes, a wider window or a terminal state.
		// Terminal transitions broadcast all three groups, so this cannot sleep
		// through one.
		e.outCond.Wait()
		e.mu.Unlock()
	}
}

func (e *Execution) nextOutputLocked(a *attachment, preferOut bool) (stream uint8, off uint64, ok bool) {
	try := func(s uint8) (uint64, bool) {
		var log = e.stdout.log
		sent := a.sentStdout
		win := a.winStdout
		if s == wire.StreamStderr {
			log = e.stderr.log
			sent = a.sentStderr
			win = a.winStderr
		}
		_, end := log.Bounds()
		limit := win
		if limit > end {
			limit = end
		}
		if sent < limit {
			return sent, true
		}
		return 0, false
	}
	if preferOut {
		if o, ok := try(wire.StreamStdout); ok {
			return wire.StreamStdout, o, true
		}
		if o, ok := try(wire.StreamStderr); ok {
			return wire.StreamStderr, o, true
		}
	} else {
		if o, ok := try(wire.StreamStderr); ok {
			return wire.StreamStderr, o, true
		}
		if o, ok := try(wire.StreamStdout); ok {
			return wire.StreamStdout, o, true
		}
	}
	return 0, 0, false
}

func (e *Execution) shutdown() {
	e.requestCancel("broker shutdown", false)
	e.mu.Lock()
	a := e.attach
	e.attach = nil
	e.mu.Unlock()
	if a != nil {
		a.close()
	}
}

func (e *Execution) retire() {
	e.mu.Lock()
	if e.retired {
		e.mu.Unlock()
		return
	}
	e.retired = true
	e.state = StateExpired
	a := e.attach
	e.attach = nil
	stdin, stdout, stderr := e.stdinFile, e.stdoutFile, e.stderrFile
	if e.detachTimer != nil {
		e.detachTimer.Stop()
	}
	if e.drainTimer != nil {
		e.drainTimer.Stop()
	}
	if e.execDeadline != nil {
		e.execDeadline.Stop()
	}
	if e.retentionTimer != nil {
		e.retentionTimer.Stop()
	}
	e.mu.Unlock()
	if a != nil {
		a.close()
	}
	if stdin != nil {
		_ = stdin.Close()
	}
	if stdout != nil {
		_ = stdout.Close()
	}
	if stderr != nil {
		_ = stderr.Close()
	}
	e.cfg.Logger.Printf("exec %s: retired", e.id)
}

func (e *Execution) isExpired(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.retired || !e.state.Terminal() || e.attach != nil {
		return false
	}
	if e.cfg.RetentionTTL <= 0 {
		return true
	}
	return now.Sub(e.terminalAt) >= e.cfg.RetentionTTL
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func mustJSON(v any) []byte {
	b, err := wire.EncodeJSON(v)
	if err != nil {
		panic(err)
	}
	return b
}
