// Package client implements the reconnecting RelayExec endpoint.
//
// The client keeps stdin bytes until the broker acknowledges them, resumes
// output from its delivered cursors, and never treats a socket close as a
// successful FIN or exit. One Run owns one execution identity.
package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"reflect"
	"sync"
	"time"

	"relayexec/internal/replay"
	"relayexec/internal/wire"
)

// Config controls client retention and reconnect behavior.
type Config struct {
	InputCapacity  int
	OutputCapacity int

	HandshakeTimeout  time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	KeepAliveInterval time.Duration
	ReconnectDeadline time.Duration
	CancelWait        time.Duration
	MinBackoff        time.Duration
	MaxBackoff        time.Duration

	// Backoff overrides jittered exponential backoff when set. It receives the
	// zero-based retry number.
	Backoff func(retry int) time.Duration
}

func DefaultConfig() Config {
	return Config{
		InputCapacity:     256 << 10,
		OutputCapacity:    256 << 10,
		HandshakeTimeout:  5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       90 * time.Second,
		KeepAliveInterval: 30 * time.Second,
		ReconnectDeadline: 60 * time.Second,
		CancelWait:        5 * time.Second,
		MinBackoff:        25 * time.Millisecond,
		MaxBackoff:        time.Second,
	}
}

func (c *Config) normalize() error {
	if c.InputCapacity <= 0 || c.OutputCapacity <= 0 {
		return errors.New("client: capacities must be positive")
	}
	if c.InputCapacity > 64<<20 || c.OutputCapacity > 64<<20 {
		return errors.New("client: capacities above 64 MiB are not supported")
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = 5 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 10 * time.Second
	}
	if c.KeepAliveInterval <= 0 {
		c.KeepAliveInterval = 30 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 3 * c.KeepAliveInterval
	}
	if c.ReconnectDeadline <= 0 {
		c.ReconnectDeadline = 60 * time.Second
	}
	if c.CancelWait <= 0 {
		c.CancelWait = 5 * time.Second
	}
	if c.MinBackoff <= 0 {
		c.MinBackoff = 25 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = time.Second
	}
	if c.MaxBackoff < c.MinBackoff {
		return errors.New("client: MaxBackoff is smaller than MinBackoff")
	}
	return nil
}

// Dial opens one transport connection. The context bounds dialing and must be
// honored by the implementation.
type Dial func(ctx context.Context) (net.Conn, error)

// Client runs one managed command at a time per Run call. It is safe to reuse
// a Client for independent Run calls.
type Client struct {
	cfg  Config
	dial Dial
}

func New(cfg Config, dial Dial) (*Client, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	if dial == nil {
		return nil, errors.New("client: dial function is required")
	}
	return &Client{cfg: cfg, dial: dial}, nil
}

// Result describes the terminal view of an execution. A nil error means the
// child's output was delivered to its final lengths and its terminal state was
// observed; it does not mean the child exited zero.
type Result struct {
	Instance   string
	Execution  string
	State      string
	Code       *int
	Signal     string
	Reason     string
	StartCount int

	StdoutLength   uint64
	StderrLength   uint64
	OutputComplete bool
	Stdin          wire.StdinState

	InputProduced   uint64
	DeliveredStdout uint64
	DeliveredStderr uint64
	Connections     int
	Attachments     int
	Reconnects      int
	BytesSent       uint64
	BytesAcked      uint64
}

// Error is a terminal client-side failure with a stable reason.
type Error struct {
	Code        wire.Code
	Message     string
	Cause       error
	Unknown     bool
	Unconfirmed bool
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Cause != nil && e.Message != "" {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Cause)
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Code, e.Cause)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.Cause }

type transportError struct{ err error }

func (e *transportError) Error() string { return "transport: " + e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

func isFatal(err error) bool {
	var ce *Error
	return errors.As(err, &ce)
}

type state struct {
	mu   sync.Mutex
	cond *sync.Cond
	cfg  Config

	id     string
	secret string
	spec   wire.Spec

	inLog        *replay.Log
	inProduced   uint64
	inAccepted   uint64
	finIntent    bool
	finRecorded  bool
	finLength    uint64
	stdinClosed  bool
	stdinFailure string
	inputErr     error
	stopInput    bool

	deliveredOut uint64
	deliveredErr uint64
	sinkErr      error

	instance    string
	startSent   bool
	readySeen   bool
	attachments int
	connections int
	generation  uint64
	lastReady   wire.Ready
	exit        *wire.Exit

	cancel func(error)
}

func newState(cfg Config, id, secret string, spec wire.Spec) (*state, error) {
	inLog, err := replay.New(cfg.InputCapacity)
	if err != nil {
		return nil, err
	}
	st := &state{
		cfg:    cfg,
		id:     id,
		secret: secret,
		spec:   spec,
		inLog:  inLog,
	}
	st.cond = sync.NewCond(&st.mu)
	return st, nil
}

func (st *state) hasStarted() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.startSent
}

func (st *state) produce(ctx context.Context, r io.Reader) {
	buf := make([]byte, wire.MaxDataPayload)
	for {
		st.mu.Lock()
		for st.inLog.Available() == 0 && !st.stopInput && st.inputErr == nil && ctx.Err() == nil {
			st.cond.Wait()
		}
		if st.stopInput || st.inputErr != nil || ctx.Err() != nil {
			st.mu.Unlock()
			return
		}
		n := st.inLog.Available()
		if n > len(buf) {
			n = len(buf)
		}
		st.mu.Unlock()

		nr, rerr := r.Read(buf[:n])
		if nr < 0 || nr > n {
			nr = 0
			rerr = fmt.Errorf("reader returned invalid count %d", nr)
		}

		st.mu.Lock()
		if nr > 0 {
			if st.stopInput {
				st.mu.Unlock()
				return
			}
			if aerr := st.inLog.Append(buf[:nr]); aerr != nil {
				st.inputErr = fmt.Errorf("retain stdin: %w", aerr)
				st.mu.Unlock()
				st.cancel(st.inputErr)
				return
			}
			st.inProduced += uint64(nr)
		}
		if rerr != nil {
			// A reader that has ended never yields more bytes, so this goroutine
			// must exit. Re-reading an exhausted reader spins a core for as long
			// as the session lives, which starves every other session sharing the
			// process.
			if errors.Is(rerr, io.EOF) {
				st.finIntent = true
			} else if !st.stopInput {
				st.inputErr = fmt.Errorf("read stdin: %w", rerr)
				st.mu.Unlock()
				st.cancel(st.inputErr)
				return
			}
			st.cond.Broadcast()
			st.mu.Unlock()
			return
		}
		st.cond.Broadcast()
		st.mu.Unlock()
	}
}

// Run executes spec and streams stdin/stdout/stderr. A non-nil Result is returned
// whenever the broker supplied a terminal record, even if err is non-nil.
func (c *Client) Run(ctx context.Context, spec wire.Spec, stdin io.Reader, stdout, stderr io.Writer) (Result, error) {
	if err := spec.Validate(); err != nil {
		return Result{}, &Error{Code: wire.CodeMalformed, Message: "invalid command", Cause: err}
	}
	if stdin == nil {
		stdin = bytes.NewReader(nil)
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	id, err := wire.NewID()
	if err != nil {
		return Result{}, err
	}
	secret, err := wire.NewID()
	if err != nil {
		return Result{}, err
	}
	st, err := newState(c.cfg, id, secret, spec)
	if err != nil {
		return Result{}, err
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	st.cancel = cancel

	go st.produce(runCtx, stdin)

	deadline := time.Now().Add(c.cfg.ReconnectDeadline)
	retry := 0
	var lastErr error
	for {
		if cause := context.Cause(runCtx); cause != nil {
			st.mu.Lock()
			res := st.resultLocked()
			started := st.startSent
			st.mu.Unlock()
			if started && res.State != string(stateExited) {
				return res, &Error{
					Code:        wire.CodeCancelUnconfirmed,
					Message:     "cancelled while disconnected; the broker may still own the process",
					Cause:       cause,
					Unconfirmed: true,
				}
			}
			return res, cause
		}

		dctx, dcancel := context.WithTimeout(runCtx, c.cfg.HandshakeTimeout)
		conn, derr := c.dial(dctx)
		dcancel()
		if derr != nil {
			lastErr = &transportError{err: derr}
		} else {
			st.mu.Lock()
			st.connections++
			st.mu.Unlock()
			res, aerr := c.runAttempt(runCtx, conn, st, stdout, stderr)
			if res != nil {
				return *res, aerr
			}
			lastErr = aerr
			if isFatal(aerr) {
				st.mu.Lock()
				res := st.resultLocked()
				st.mu.Unlock()
				return res, aerr
			}
		}

		if time.Now().After(deadline) {
			st.mu.Lock()
			res := st.resultLocked()
			started := st.startSent
			st.mu.Unlock()
			if started {
				return res, &Error{
					Code:    wire.CodeUnknownOutcome,
					Message: "reconnect deadline exceeded; broker outcome is unknown",
					Cause:   lastErr,
					Unknown: true,
				}
			}
			return res, lastErr
		}

		if !c.sleep(runCtx, c.backoff(retry)) {
			retry++
			continue
		}
		retry++
	}
}

func (c *Client) backoff(retry int) time.Duration {
	if c.cfg.Backoff != nil {
		return c.cfg.Backoff(retry)
	}
	d := c.cfg.MinBackoff
	for i := 0; i < retry && d < c.cfg.MaxBackoff; i++ {
		d *= 2
		if d > c.cfg.MaxBackoff {
			d = c.cfg.MaxBackoff
		}
	}
	if d <= 0 {
		return c.cfg.MinBackoff
	}
	// Full jitter avoids synchronized reconnects from many clients.
	return time.Duration(rand.Int63n(int64(d))) + c.cfg.MinBackoff/2
}

func (c *Client) sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return false
		default:
			return true
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

const stateExited = "exited"

func (st *state) resultLocked() Result {
	r := Result{
		Instance:        st.instance,
		Execution:       st.id,
		State:           st.lastReady.State,
		StdoutLength:    st.lastReady.Stdout.End,
		StderrLength:    st.lastReady.Stderr.End,
		OutputComplete:  true,
		InputProduced:   st.inProduced,
		DeliveredStdout: st.deliveredOut,
		DeliveredStderr: st.deliveredErr,
		Connections:     st.connections,
		Attachments:     st.attachments,
		StartCount:      st.lastReady.StartCount,
		Stdin:           st.lastReady.Stdin,
	}
	if r.Attachments > 1 {
		r.Reconnects = r.Attachments - 1
	}
	if st.exit != nil {
		r.State = st.exit.State
		r.Code = st.exit.Code
		r.Signal = st.exit.Signal
		r.Reason = st.exit.Reason
		r.StdoutLength = st.exit.StdoutLength
		r.StderrLength = st.exit.StderrLength
		r.OutputComplete = st.exit.OutputComplete
		r.Stdin = st.exit.Stdin
	}
	if r.State == "" {
		r.State = "unknown"
	}
	return r
}

// setExitLocked records a terminal record and validates that repeated records
// agree. It returns a protocol error on disagreement.
func (st *state) setExitLocked(x *wire.Exit) error {
	if x == nil {
		return nil
	}
	st.stopInput = true
	if st.exit == nil {
		cp := *x
		if cp.Code != nil {
			code := *cp.Code
			cp.Code = &code
		}
		st.exit = &cp
		st.cond.Broadcast()
		return nil
	}
	a, b := st.exit, x
	if !reflect.DeepEqual(a.Code, b.Code) || a.Signal != b.Signal || a.State != b.State ||
		a.StdoutLength != b.StdoutLength || a.StderrLength != b.StderrLength ||
		a.OutputComplete != b.OutputComplete || a.Reason != b.Reason {
		return wire.ProtoErr(wire.CodeBadState, "conflicting terminal records", false)
	}
	if !reflect.DeepEqual(a.Stdin, b.Stdin) {
		return wire.ProtoErr(wire.CodeBadState, "conflicting stdin terminal state", false)
	}
	return nil
}
