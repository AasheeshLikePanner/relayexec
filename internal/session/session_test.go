package session_test

import (
	"encoding/binary"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"relayexec/internal/session"
	"relayexec/internal/testproc"
	"relayexec/internal/wire"
)

// TestHelperProcess runs a deterministic child when the broker launches this
// test binary. Normal test runs return immediately.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("RELAYEXEC_HELPER") != "1" {
		return
	}
	for i, a := range os.Args {
		if a == "--" {
			os.Exit(testproc.Main(os.Args[i+1:]))
		}
	}
	os.Exit(2)
}

func startBroker(t *testing.T, mutate func(*session.Config)) (*session.Broker, string) {
	t.Helper()
	cfg := session.DefaultConfig()
	cfg.InputCapacity = 16 << 10
	cfg.OutputCapacity = 16 << 10
	cfg.ReconnectGrace = 5 * time.Second
	cfg.DrainDeadline = 2 * time.Second
	cfg.RetentionTTL = time.Minute
	cfg.TombstoneTTL = time.Minute
	cfg.HandshakeTimeout = 2 * time.Second
	cfg.WriteTimeout = 2 * time.Second
	cfg.KeepAliveInterval = 50 * time.Millisecond
	cfg.IdleTimeout = 3 * time.Second
	cfg.TerminalLinger = 50 * time.Millisecond
	if mutate != nil {
		mutate(&cfg)
	}
	b, err := session.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if serr := b.Serve(ln); serr != nil && serr != session.ErrBrokerClosed {
			t.Logf("serve: %v", serr)
		}
	}()
	t.Cleanup(func() { _ = b.Close() })
	return b, addr
}

func lookPath(t *testing.T, name string) string {
	t.Helper()
	p, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("%s not available: %v", name, err)
	}
	return p
}

type raw struct {
	t    *testing.T
	conn net.Conn
}

func dialRaw(t *testing.T, addr string) (*raw, wire.HelloAck) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	r := &raw{t: t, conn: conn}
	r.send(wire.Frame{Kind: wire.KindHello, Stream: wire.StreamControl})
	f := r.recv()
	if f.Kind != wire.KindHelloAck {
		t.Fatalf("expected HELLO_ACK, got %s", f.Kind)
	}
	var ack wire.HelloAck
	if err := wire.DecodeJSON(f.Payload, &ack); err != nil {
		t.Fatal(err)
	}
	return r, ack
}

func (r *raw) send(f wire.Frame) {
	r.t.Helper()
	if err := wire.WriteFrame(r.conn, f); err != nil {
		r.t.Fatalf("write %s: %v", f.Kind, err)
	}
}

func (r *raw) recv() wire.Frame {
	r.t.Helper()
	_ = r.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	f, err := wire.ReadFrame(r.conn)
	if err != nil {
		r.t.Fatalf("read: %v", err)
	}
	return f
}

func (r *raw) start(ack wire.HelloAck, spec wire.Spec) (wire.Ready, string, string) {
	r.t.Helper()
	id, err := wire.NewID()
	if err != nil {
		r.t.Fatal(err)
	}
	secret, err := wire.NewID()
	if err != nil {
		r.t.Fatal(err)
	}
	payload, err := wire.EncodeJSON(wire.Start{Instance: ack.Instance, Execution: id, Secret: secret, Spec: spec})
	if err != nil {
		r.t.Fatal(err)
	}
	r.send(wire.Frame{Kind: wire.KindStart, Stream: wire.StreamControl, Payload: payload})
	return r.ready(), id, secret
}

func (r *raw) resume(instance, id, secret string, out, errOut uint64) wire.Ready {
	r.t.Helper()
	payload, err := wire.EncodeJSON(wire.Resume{
		Instance: instance, Execution: id, Secret: secret,
		StdoutDelivered: out, StderrDelivered: errOut,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	r.send(wire.Frame{Kind: wire.KindResume, Stream: wire.StreamControl, Payload: payload})
	return r.ready()
}

// ready consumes READY plus the stdin WINDOW that follows it, and opens the
// output windows so the broker may stream stdout/stderr.
func (r *raw) ready() wire.Ready {
	r.t.Helper()
	f := r.recv()
	if f.Kind != wire.KindReady {
		r.t.Fatalf("expected READY, got %s: %s", f.Kind, string(f.Payload))
	}
	var rd wire.Ready
	if err := wire.DecodeJSON(f.Payload, &rd); err != nil {
		r.t.Fatal(err)
	}
	w := r.recv()
	if w.Kind != wire.KindWindow || w.Stream != wire.StreamStdin {
		r.t.Fatalf("expected stdin WINDOW after READY, got %s", w.Kind)
	}
	r.send(wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStdout, Offset: 1 << 20})
	r.send(wire.Frame{Kind: wire.KindWindow, Stream: wire.StreamStderr, Offset: 1 << 20})
	return rd
}

// TestStaleAttachmentIsFenced verifies a replaced connection cannot mutate the
// session, while the current generation still completes normally.
func TestStaleAttachmentIsFenced(t *testing.T) {
	_, addr := startBroker(t, nil)
	spec := wire.Spec{Argv: []string{lookPath(t, "cat")}, Cwd: t.TempDir()}

	first, ack := dialRaw(t, addr)
	rd1, id, secret := first.start(ack, spec)
	if rd1.Generation != 1 {
		t.Fatalf("first generation = %d, want 1", rd1.Generation)
	}

	second, ack2 := dialRaw(t, addr)
	rd2 := second.resume(ack2.Instance, id, secret, 0, 0)
	if rd2.Generation != 2 {
		t.Fatalf("second generation = %d, want 2", rd2.Generation)
	}

	// Fencing closes the replaced transport. A queued stale control therefore
	// cannot reach the session, and the connection must be unusable.
	_ = first.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = first.conn.Write([]byte{wire.Version, uint8(wire.KindFin), wire.StreamStdin, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	_ = first.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if f, err := wire.ReadFrame(first.conn); err == nil {
		t.Fatalf("stale connection still readable: %s", f.Kind)
	}

	// The current generation writes the only input and observes the output.
	second.send(wire.Frame{Kind: wire.KindData, Stream: wire.StreamStdin, Offset: 0, Payload: []byte("hi")})
	second.send(wire.Frame{Kind: wire.KindFin, Stream: wire.StreamStdin, Offset: 2})

	var out []byte
	var exit wire.Exit
	for {
		f := second.recv()
		switch f.Kind {
		case wire.KindData:
			if f.Stream != wire.StreamStdout {
				second.t.Fatalf("unexpected data stream %d", f.Stream)
			}
			out = append(out, f.Payload...)
			second.send(wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdout, Offset: uint64(len(out))})
		case wire.KindExit:
			if err := wire.DecodeJSON(f.Payload, &exit); err != nil {
				t.Fatal(err)
			}
			goto done
		}
	}
done:
	if string(out) != "hi" {
		t.Fatalf("stdout = %q, want %q", out, "hi")
	}
	if exit.State != "exited" || exit.Code == nil || *exit.Code != 0 {
		t.Fatalf("exit = %+v, want exited code 0", exit)
	}
	if !exit.Stdin.FinRecorded || !exit.Stdin.PipeClosed {
		t.Fatalf("stdin state = %+v, want recorded and closed", exit.Stdin)
	}
}

// TestGraceExpiryAndRetention checks that a detached session is killed after
// the reconnect grace, reported as cancelled, then expires into a tombstone.
func TestGraceExpiryAndRetention(t *testing.T) {
	t.Setenv("RELAYEXEC_HELPER", "1")
	_, addr := startBroker(t, func(c *session.Config) {
		c.ReconnectGrace = 100 * time.Millisecond
		c.RetentionTTL = 500 * time.Millisecond
	})
	report := filepath.Join(t.TempDir(), "report.jsonl")
	spec := wire.Spec{
		Argv: []string{os.Args[0], "-test.run=^TestHelperProcess$", "--", "sink",
			"--seed", "5", "--report", report},
		Cwd: t.TempDir(),
	}

	conn, ack := dialRaw(t, addr)
	_, id, secret := conn.start(ack, spec)

	pid := waitForStartPID(t, report)
	_ = conn.conn.Close()

	waitForExit(t, pid, 3*time.Second)

	next, ack2 := dialRaw(t, addr)
	rd := next.resume(ack2.Instance, id, secret, 0, 0)
	if rd.State != "cancelled" {
		t.Fatalf("state after grace = %q, want cancelled", rd.State)
	}
	if rd.StartCount != 1 {
		t.Fatalf("start count = %d, want 1", rd.StartCount)
	}
	if !rd.Stdin.FinRecorded {
		// The producer never reached EOF, so the FIN must not be invented.
		if rd.Stdin.Failure == "" {
			t.Fatalf("detached execution reported no input failure: %+v", rd.Stdin)
		}
	}

	time.Sleep(900 * time.Millisecond)

	last, ack3 := dialRaw(t, addr)
	payload, err := wire.EncodeJSON(wire.Resume{Instance: ack3.Instance, Execution: id, Secret: secret})
	if err != nil {
		t.Fatal(err)
	}
	last.send(wire.Frame{Kind: wire.KindResume, Stream: wire.StreamControl, Payload: payload})
	f := last.recv()
	if f.Kind != wire.KindError {
		t.Fatalf("resume after retention produced %s, want ERROR", f.Kind)
	}
	var ep wire.ErrorPayload
	if err := wire.DecodeJSON(f.Payload, &ep); err != nil {
		t.Fatal(err)
	}
	if ep.Code != wire.CodeUnknownOutcome {
		t.Fatalf("expired resume error = %s, want %s", ep.Code, wire.CodeUnknownOutcome)
	}

	starts := 0
	for _, r := range readReportLines(t, report) {
		if r.Event == "start" {
			starts++
		}
	}
	if starts != 1 {
		t.Fatalf("child start lines = %d, want 1", starts)
	}
}

// TestOutputCursorGapRejected rejects a resume cursor outside retained output.
func TestOutputCursorGapRejected(t *testing.T) {
	_, addr := startBroker(t, nil)
	spec := wire.Spec{Argv: []string{lookPath(t, "cat")}, Cwd: t.TempDir()}

	conn, ack := dialRaw(t, addr)
	_, id, secret := conn.start(ack, spec)

	next, ack2 := dialRaw(t, addr)
	payload, err := wire.EncodeJSON(wire.Resume{
		Instance: ack2.Instance, Execution: id, Secret: secret,
		StdoutDelivered: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	next.send(wire.Frame{Kind: wire.KindResume, Stream: wire.StreamControl, Payload: payload})
	f := next.recv()
	if f.Kind != wire.KindError {
		t.Fatalf("out-of-range resume produced %s, want ERROR", f.Kind)
	}
	var ep wire.ErrorPayload
	if err := wire.DecodeJSON(f.Payload, &ep); err != nil {
		t.Fatal(err)
	}
	if ep.Code != wire.CodeRetentionGap {
		t.Fatalf("error = %s, want %s", ep.Code, wire.CodeRetentionGap)
	}
}

// TestBadHandshakeRejected sends a bad version and then checks the broker still
// serves a valid session.
func TestBadHandshakeRejected(t *testing.T) {
	_, addr := startBroker(t, nil)

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	bad := make([]byte, wire.HeaderSize)
	bad[0] = 9 // unsupported version
	bad[1] = uint8(wire.KindHello)
	binary.BigEndian.PutUint32(bad[4:8], 0)
	if _, err := conn.Write(bad); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	f, err := wire.ReadFrame(conn)
	if err != nil {
		t.Fatalf("expected an ERROR frame, got %v", err)
	}
	if f.Kind != wire.KindError {
		t.Fatalf("frame = %s, want ERROR", f.Kind)
	}
	var ep wire.ErrorPayload
	if err := wire.DecodeJSON(f.Payload, &ep); err != nil {
		t.Fatal(err)
	}
	if ep.Code != wire.CodeBadVersion {
		t.Fatalf("error = %s, want %s", ep.Code, wire.CodeBadVersion)
	}

	// The broker is still healthy.
	spec := wire.Spec{Argv: []string{lookPath(t, "true")}, Cwd: t.TempDir()}
	good, ack := dialRaw(t, addr)
	good.start(ack, spec)
	for {
		f := good.recv()
		if f.Kind == wire.KindExit {
			var exit wire.Exit
			if err := wire.DecodeJSON(f.Payload, &exit); err != nil {
				t.Fatal(err)
			}
			if exit.State != "exited" || exit.Code == nil || *exit.Code != 0 {
				t.Fatalf("exit = %+v", exit)
			}
			return
		}
	}
}

func readReportLines(t *testing.T, path string) []testproc.Report {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read report: %v", err)
	}
	var out []testproc.Report
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var r testproc.Report
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("parse report: %v", err)
		}
		out = append(out, r)
	}
	return out
}

func waitForStartPID(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.ReadFile(path); err == nil {
			for _, r := range readReportLines(t, path) {
				if r.Event == "start" && r.PID > 0 {
					return r.PID
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("child never reported a start line in %s", path)
	return 0
}

func waitForExit(t *testing.T, pid int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("child pid %d still alive after %v", pid, within)
}
