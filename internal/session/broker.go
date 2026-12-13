package session

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"relayexec/internal/wire"
)

var ErrBrokerClosed = errors.New("session: broker is closed")

// Broker owns process executions and accepts authenticated local attachments.
// It contains no transport authentication beyond the OS user trust boundary.
type Broker struct {
	cfg      Config
	instance string
	reg      *registry
	sem      chan struct{}
	closed   chan struct{}
	once     sync.Once
	wg       sync.WaitGroup
	lnMu     sync.Mutex
	ln       net.Listener
}

// NewBroker validates cfg and generates a random broker instance identity.
func NewBroker(cfg Config) (*Broker, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	inst := cfg.InstanceID
	if inst == "" {
		var err error
		inst, err = wire.NewID()
		if err != nil {
			return nil, fmt.Errorf("session: generate instance id: %w", err)
		}
	} else if !wire.ValidID(inst) {
		return nil, errors.New("session: InstanceID must be 32 lowercase hex characters")
	}
	b := &Broker{
		cfg:      cfg,
		instance: inst,
		sem:      make(chan struct{}, cfg.MaxConns),
		closed:   make(chan struct{}),
	}
	b.reg = newRegistry(b)
	go b.reg.sweepLoop(b.closed, cfg.SweepInterval)
	return b, nil
}

func (b *Broker) Instance() string { return b.instance }

// Serve accepts connections until Close is called. A closed listener results in
// ErrBrokerClosed when the broker itself was closed, and the underlying error
// otherwise.
func (b *Broker) Serve(ln net.Listener) error {
	b.lnMu.Lock()
	select {
	case <-b.closed:
		b.lnMu.Unlock()
		return ErrBrokerClosed
	default:
	}
	b.ln = ln
	b.lnMu.Unlock()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-b.closed:
				return ErrBrokerClosed
			default:
			}
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			return err
		}
		select {
		case b.sem <- struct{}{}:
		default:
			// Refuse excess concurrent handshakes/connections without blocking
			// the accept loop.
			_ = conn.Close()
			continue
		}
		b.wg.Add(1)
		go func(c net.Conn) {
			defer b.wg.Done()
			defer func() { <-b.sem }()
			b.handleConn(c)
		}(conn)
	}
}

// Close stops accepting, cancels all live executions and closes their current
// attachments. Retained terminal state is discarded.
func (b *Broker) Close() error {
	var err error
	b.once.Do(func() {
		close(b.closed)
		b.lnMu.Lock()
		ln := b.ln
		b.lnMu.Unlock()
		if ln != nil {
			err = ln.Close()
		}
		b.reg.shutdownAll()
		b.wg.Wait()
	})
	return err
}

func (b *Broker) handleConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(b.cfg.HandshakeTimeout))

	f, err := wire.ReadFrame(conn)
	if err != nil {
		b.writeHandshakeError(conn, err)
		return
	}
	if f.Kind != wire.KindHello || f.Stream != wire.StreamControl || len(f.Payload) != 0 {
		b.writeError(conn, wire.CodeBadState, "first frame must be HELLO with an empty payload", false)
		return
	}
	ack := wire.HelloAck{
		Instance:  b.instance,
		Version:   wire.Version,
		MaxData:   wire.MaxDataPayload,
		MaxCtrl:   wire.MaxControlPayload,
		Reconnect: true,
	}
	if err := b.writeControl(conn, wire.Frame{Kind: wire.KindHelloAck, Stream: wire.StreamControl, Payload: mustJSON(ack)}); err != nil {
		return
	}

	f, err = wire.ReadFrame(conn)
	if err != nil {
		b.writeHandshakeError(conn, err)
		return
	}
	var (
		ex     *Execution
		delOut uint64
		delErr uint64
	)
	switch f.Kind {
	case wire.KindStart:
		var s wire.Start
		if err := wire.DecodeJSON(f.Payload, &s); err != nil {
			b.writeError(conn, wire.CodeMalformed, err.Error(), false)
			return
		}
		if s.Instance != b.instance {
			b.writeError(conn, wire.CodeInstanceMismatch, "broker instance does not match; refusing to start", false)
			return
		}
		if err := validateStart(s); err != nil {
			b.writeProtocolError(conn, err)
			return
		}
		var created bool
		ex, created, err = b.reg.reserveStart(s.Execution, s.Secret, s.Spec)
		if err != nil {
			b.writeProtocolError(conn, err)
			return
		}
		if created {
			ex.startOnce.Do(ex.start)
		}
	case wire.KindResume:
		var r wire.Resume
		if err := wire.DecodeJSON(f.Payload, &r); err != nil {
			b.writeError(conn, wire.CodeMalformed, err.Error(), false)
			return
		}
		if r.Instance != b.instance {
			b.writeError(conn, wire.CodeInstanceMismatch, "broker instance does not match; refusing to resume", false)
			return
		}
		if !wire.ValidID(r.Execution) || !wire.ValidID(r.Secret) {
			b.writeError(conn, wire.CodeMalformed, "invalid execution id or secret", false)
			return
		}
		ex, err = b.reg.resume(r.Execution, r.Secret)
		if err != nil {
			b.writeProtocolError(conn, err)
			return
		}
		delOut, delErr = r.StdoutDelivered, r.StderrDelivered
	default:
		b.writeError(conn, wire.CodeBadState, "expected START or RESUME", false)
		return
	}

	_ = conn.SetDeadline(time.Time{})
	a, err := ex.attachConn(conn, delOut, delErr)
	if err != nil {
		b.writeHandshakeError(conn, err)
		return
	}
	<-a.done
}

func validateStart(s wire.Start) error {
	if !wire.ValidID(s.Execution) || !wire.ValidID(s.Secret) {
		return wire.ProtoErr(wire.CodeMalformed, "invalid execution id or secret", false)
	}
	if err := s.Spec.Validate(); err != nil {
		return err
	}
	return nil
}

func (b *Broker) writeControl(conn net.Conn, f wire.Frame) error {
	_ = conn.SetWriteDeadline(time.Now().Add(b.cfg.WriteTimeout))
	return wire.WriteFrame(conn, f)
}

func (b *Broker) writeError(conn net.Conn, code wire.Code, message string, retryable bool) {
	_ = b.writeControl(conn, wire.ErrorFrame(code, message, retryable))
}

func (b *Broker) writeProtocolError(conn net.Conn, err error) {
	var pe *wire.ProtocolError
	if errors.As(err, &pe) {
		b.writeError(conn, pe.Code, pe.Message, pe.Retryable)
		return
	}
	b.writeError(conn, wire.CodeInternal, "internal error", false)
}

func (b *Broker) writeHandshakeError(conn net.Conn, err error) {
	var pe *wire.ProtocolError
	if errors.As(err, &pe) {
		b.writeError(conn, pe.Code, pe.Message, pe.Retryable)
		return
	}
	if errors.Is(err, io.EOF) || errors.Is(err, wire.ErrIncompleteFrame) {
		return
	}
	b.writeError(conn, wire.CodeInternal, "handshake failed", false)
}
