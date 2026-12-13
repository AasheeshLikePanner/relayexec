// Package sshtransport adapts the OpenSSH client into a RelayExec transport.
//
// It never implements SSH itself: each connection is one `ssh` process running
// the remote bridge, which speaks the RelayExec protocol to a broker socket.
// Host verification stays enabled; callers must supply a dedicated known_hosts
// file containing the pinned host key.
package sshtransport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Config describes one remote broker reachable over SSH.
type Config struct {
	Host         string
	Port         int
	IdentityFile string
	// KnownHosts must name a dedicated known_hosts file. Verification is never
	// disabled, so an empty value is a configuration error.
	KnownHosts   string
	RemoteBinary string
	RemoteSocket string
}

func (c Config) normalize() error {
	switch {
	case c.Host == "":
		return errors.New("ssh transport: host is required")
	case c.RemoteBinary == "":
		return errors.New("ssh transport: remote binary path is required")
	case c.RemoteSocket == "":
		return errors.New("ssh transport: remote socket path is required")
	case c.KnownHosts == "":
		return errors.New("ssh transport: a dedicated known_hosts file is required; host verification is not disabled")
	}
	return nil
}

// Args renders the ssh command line, exposed for logging and tests.
func (c Config) Args() []string {
	args := []string{
		"-T",
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + c.KnownHosts,
		"-o", "GlobalKnownHostsFile=/dev/null",
		"-o", "ConnectTimeout=10",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=4",
	}
	if c.Port != 0 {
		args = append(args, "-p", strconv.Itoa(c.Port))
	}
	if c.IdentityFile != "" {
		args = append(args, "-i", c.IdentityFile, "-o", "IdentitiesOnly=yes")
	}
	return append(args, c.Host, c.RemoteBinary, "bridge", "--socket", c.RemoteSocket)
}

// Dialer opens one SSH connection per call. Reconnecting therefore creates a new
// SSH process, never a new managed command.
type Dialer struct{ Config Config }

func (d Dialer) Dial(ctx context.Context) (net.Conn, error) {
	if err := d.Config.normalize(); err != nil {
		return nil, err
	}
	// The process must outlive dialing, so it is deliberately not bound to ctx.
	// ctx only bounds the start attempt.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.Command("ssh", d.Config.Args()...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	tail := &tailBuffer{max: 4 << 10}
	cmd.Stderr = tail
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("ssh transport: start ssh: %w", err)
	}
	p := &processConn{
		cmd:    cmd,
		in:     stdin,
		out:    stdout,
		stderr: tail,
		remote: fmt.Sprintf("%s:%s", d.Config.Host, d.Config.RemoteSocket),
		done:   make(chan struct{}),
	}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

// processConn is a net.Conn over one ssh process's stdio.
type processConn struct {
	cmd     *exec.Cmd
	in      io.WriteCloser
	out     io.ReadCloser
	stderr  *tailBuffer
	remote  string
	done    chan struct{}
	waitErr error

	closeOnce sync.Once
	mu        sync.Mutex
	deadline  *time.Timer
	closed    atomic.Bool
}

func (p *processConn) Read(b []byte) (int, error)  { return p.out.Read(b) }
func (p *processConn) Write(b []byte) (int, error) { return p.in.Write(b) }

func (p *processConn) Close() error {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		_ = p.in.Close()
		_ = p.out.Close()
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
	})
	return nil
}

func (p *processConn) LocalAddr() net.Addr  { return transportAddr("local") }
func (p *processConn) RemoteAddr() net.Addr { return transportAddr(p.remote) }

// SetDeadline applies to reads, which is what the protocol needs for idle
// detection. A missed deadline closes the SSH process, surfacing as a transport
// error to the caller rather than a silent hang.
func (p *processConn) SetDeadline(t time.Time) error      { return p.SetReadDeadline(t) }
func (p *processConn) SetWriteDeadline(t time.Time) error { return nil }

func (p *processConn) SetReadDeadline(t time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.deadline != nil {
		p.deadline.Stop()
		p.deadline = nil
	}
	if p.closed.Load() || t.IsZero() {
		return nil
	}
	d := time.Until(t)
	if d <= 0 {
		_ = p.Close()
		return nil
	}
	p.deadline = time.AfterFunc(d, func() { _ = p.Close() })
	return nil
}

// Stderr returns the tail of the ssh process's stderr, useful in error messages.
func (p *processConn) Stderr() string {
	if p.stderr == nil {
		return ""
	}
	return p.stderr.String()
}

type transportAddr string

func (a transportAddr) Network() string { return "ssh" }
func (a transportAddr) String() string  { return string(a) }

// tailBuffer keeps the last max bytes written to it.
type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

// Bridge connects the process's stdio to a broker socket. It returns when either
// side closes; the broker and its child are unaffected because they are owned by
// the broker process, not by this session.
func Bridge(socket string, in io.Reader, out io.Writer) error {
	conn, err := net.Dial("unix", socket)
	if err != nil {
		return fmt.Errorf("bridge: dial %s: %w", socket, err)
	}
	defer conn.Close()

	errCh := make(chan error, 2)
	go func() {
		_, cerr := io.Copy(conn, in)
		if cw, ok := conn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
		errCh <- cerr
	}()
	go func() {
		_, cerr := io.Copy(out, conn)
		errCh <- cerr
	}()
	<-errCh
	return nil
}
