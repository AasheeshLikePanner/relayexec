package client_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"os/exec"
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

	// Deterministic ordering instead of a scheduling race. The child first closes
	// its own stdin read end (`exec 0<&-`) and only then prints the marker. So the
	// instant the marker is observed, the pipe has no reader and any later write
	// must fail with EPIPE. Signalling before the close left the same race window
	// the test originally had, which is why the marker alone was not enough.
	ready := make(chan struct{})
	out := &markerWriter{marker: []byte("ready"), ready: ready}
	producer := &gatedReader{
		gate:      ready,
		remaining: 1 << 20,
		chunk:     bytes.Repeat([]byte("x"), 4096),
	}
	var errb bytes.Buffer
	res, err := c.Run(ctx, wire.Spec{
		Argv: []string{prog(t, "sh"), "-c", "exec 0<&-; printf ready; exit 0"},
		Cwd:  t.TempDir(),
	}, producer, out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (%+v)", err, res)
	}
	if res.Code == nil || *res.Code != 0 {
		t.Fatalf("code = %v", res.Code)
	}
	if res.Stdin.Failure == "" {
		t.Fatalf("expected an explicit input failure, got %+v", res.Stdin)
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

// markerWriter records stdout and closes ready the first time marker is seen.
type markerWriter struct {
	marker []byte
	ready  chan struct{}
	seen   bool
	buf    bytes.Buffer
}

func (w *markerWriter) Write(p []byte) (int, error) {
	w.buf.Write(p)
	if !w.seen && bytes.Contains(p, w.marker) {
		w.seen = true
		close(w.ready)
	}
	return len(p), nil
}

// gatedReader produces its payload only after gate is closed.
type gatedReader struct {
	gate      <-chan struct{}
	remaining int
	chunk     []byte
	off       int
}

func (r *gatedReader) Read(p []byte) (int, error) {
	<-r.gate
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
	return n, nil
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
