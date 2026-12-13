package client_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/session"
	"relayexec/internal/wire"
)

func testBroker(t *testing.T) (*session.Broker, string) {
	t.Helper()
	cfg := session.DefaultConfig()
	cfg.InputCapacity = 4 << 10
	cfg.OutputCapacity = 4 << 10
	cfg.ReconnectGrace = 2 * time.Second
	cfg.DrainDeadline = time.Second
	cfg.RetentionTTL = time.Minute
	cfg.TombstoneTTL = time.Minute
	cfg.HandshakeTimeout = 2 * time.Second
	cfg.WriteTimeout = 2 * time.Second
	cfg.KeepAliveInterval = 100 * time.Millisecond
	cfg.IdleTimeout = 2 * time.Second
	cfg.TerminalLinger = 100 * time.Millisecond
	b, err := session.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if err := b.Serve(ln); err != nil && err != session.ErrBrokerClosed {
			t.Logf("serve: %v", err)
		}
	}()
	t.Cleanup(func() { _ = b.Close() })
	return b, addr
}

func testClient(t *testing.T, addr string) *client.Client {
	t.Helper()
	cfg := client.DefaultConfig()
	cfg.InputCapacity = 4 << 10
	cfg.OutputCapacity = 4 << 10
	cfg.HandshakeTimeout = 2 * time.Second
	cfg.WriteTimeout = 2 * time.Second
	cfg.KeepAliveInterval = 100 * time.Millisecond
	cfg.IdleTimeout = 2 * time.Second
	cfg.ReconnectDeadline = 5 * time.Second
	cfg.CancelWait = 2 * time.Second
	cfg.MinBackoff = time.Millisecond
	cfg.MaxBackoff = 5 * time.Millisecond
	c, err := client.New(cfg, func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// prog resolves a standard utility through PATH so tests run on any Unix.
func prog(t *testing.T, name string) string {
	t.Helper()
	p, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("%s not available: %v", name, err)
	}
	return p
}

func TestBasicCat(t *testing.T) {
	_, addr := testBroker(t)
	c := testClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var out, errb bytes.Buffer
	res, err := c.Run(ctx, wire.Spec{Argv: []string{prog(t, "cat")}, Cwd: t.TempDir()},
		strings.NewReader("hello world\n"), &out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (result %+v)", err, res)
	}
	if out.String() != "hello world\n" {
		t.Fatalf("stdout = %q", out.String())
	}
	if errb.Len() != 0 {
		t.Fatalf("stderr = %q", errb.String())
	}
	if res.Code == nil || *res.Code != 0 {
		t.Fatalf("code = %v", res.Code)
	}
	if res.StartCount != 1 || res.Attachments != 1 {
		t.Fatalf("start=%d attachments=%d", res.StartCount, res.Attachments)
	}
	if res.InputProduced != 12 || res.Stdin.Accepted != 12 || res.Stdin.Written != 12 {
		t.Fatalf("input state = %+v produced=%d", res.Stdin, res.InputProduced)
	}
	if !res.Stdin.FinRecorded || !res.Stdin.PipeClosed {
		t.Fatalf("FIN state = %+v", res.Stdin)
	}
}

func TestExitStatusAndStreams(t *testing.T) {
	_, addr := testBroker(t)
	c := testClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var out, errb bytes.Buffer
	res, err := c.Run(ctx, wire.Spec{
		Argv: []string{prog(t, "sh"), "-c", "printf out; printf err >&2; exit 7"},
		Cwd:  t.TempDir(),
	}, strings.NewReader(""), &out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (%+v)", err, res)
	}
	if out.String() != "out" || errb.String() != "err" {
		t.Fatalf("stdout=%q stderr=%q", out.String(), errb.String())
	}
	if res.Code == nil || *res.Code != 7 {
		t.Fatalf("code = %v", res.Code)
	}
	if res.StdoutLength != 3 || res.StderrLength != 3 || !res.OutputComplete {
		t.Fatalf("lengths = %+v", res)
	}
}

func TestEarlyExitDoesNotHang(t *testing.T) {
	_, addr := testBroker(t)
	c := testClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// The child closes its own stdin read end *before* announcing readiness, so
	// the write end has no reader by the time any byte is sent. That is what
	// makes the failure deterministic: the very first pipe write fails with
	// EPIPE no matter how long the child lives afterwards.
	//
	// Readiness is signalled through a file rather than stdout, because a
	// fast-exiting child can lose its stdout to the broker's exit-time drain.
	// The child then waits for the go file, which the producer creates once its
	// first chunk has been handed over.
	//
	// Leaving the read end open until the child exits is not deterministic: the
	// broker then fills the pipe (exactly one buffer), the child exits while the
	// pipe is full, and teardown closes stdin before any write observes EPIPE.
	// That produced Written:65536 with no failure at all.
	dir := t.TempDir()
	readyPath := filepath.Join(dir, "ready")
	goPath := filepath.Join(dir, "go")
	script := fmt.Sprintf("exec 0<&-; : > %q; while [ ! -e %q ]; do sleep 0.01; done; exit 0", readyPath, goPath)

	producer := &gatedReader{
		readyPath: readyPath,
		goPath:    goPath,
		remaining: 8 << 20,
		chunk:     bytes.Repeat([]byte("x"), 4096),
	}
	var out, errb bytes.Buffer
	res, err := c.Run(ctx, wire.Spec{
		Argv: []string{prog(t, "sh"), "-c", script},
		Cwd:  t.TempDir(),
	}, producer, &out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (%+v)", err, res)
	}
	if res.Code == nil || *res.Code != 0 {
		t.Fatalf("code = %v", res.Code)
	}
	if res.Stdin.Failure == "" {
		t.Fatalf("expected an explicit input failure, got %+v", res.Stdin)
	}
	if res.Stdin.FinRecorded {
		t.Fatalf("a child that closed stdin must not be reported as having recorded a FIN: %+v", res.Stdin)
	}
	// Bytes accepted into the broker are never reported as written once the pipe
	// is gone, and the child consumed nothing.
	if res.Stdin.Written > res.Stdin.Accepted {
		t.Fatalf("written %d exceeds accepted %d", res.Stdin.Written, res.Stdin.Accepted)
	}
	if res.InputProduced < res.Stdin.Accepted {
		t.Fatalf("produced %d below accepted %d", res.InputProduced, res.Stdin.Accepted)
	}
}

// gatedReader produces its payload only once the child has announced readiness,
// and creates the go file as soon as its first chunk has been handed over.
type gatedReader struct {
	readyPath string
	goPath    string
	remaining int
	chunk     []byte
	off       int
	opened    bool
	released  bool
}

func (r *gatedReader) Read(p []byte) (int, error) {
	if !r.opened {
		if err := waitForFile(r.readyPath, 5*time.Second); err != nil {
			return 0, err
		}
		r.opened = true
	}
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if r.off >= len(r.chunk) {
		r.off = 0
	}
	if rem := r.remaining; rem < len(p) {
		p = p[:rem]
	}
	n := copy(p, r.chunk[r.off:])
	r.off += n
	r.remaining -= n
	if !r.released {
		// The first chunk is now the client's. Let the child exit so its stdin
		// read end closes and the broker's pipe write fails with EPIPE.
		r.released = true
		_ = os.WriteFile(r.goPath, nil, 0o600)
	}
	return n, nil
}

// waitForFile blocks until path exists or the deadline passes.
func waitForFile(path string, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for child marker %s", path)
		}
		time.Sleep(time.Millisecond)
	}
}

type countingReader struct {
	remaining int
	chunk     []byte
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, context.Canceled
	}
	n := len(p)
	if n > len(r.chunk) {
		n = len(r.chunk)
	}
	if n > r.remaining {
		n = r.remaining
	}
	copy(p, r.chunk[:n])
	r.remaining -= n
	return n, nil
}
