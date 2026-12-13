package client_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/fault"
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

func brokerWith(t *testing.T, mutate func(*session.Config)) (*session.Broker, string) {
	t.Helper()
	cfg := session.DefaultConfig()
	cfg.InputCapacity = 64 << 10
	cfg.OutputCapacity = 16 << 10
	cfg.ReconnectGrace = 2 * time.Second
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

func fastClientConfig() client.Config {
	cfg := client.DefaultConfig()
	cfg.InputCapacity = 64 << 10
	cfg.OutputCapacity = 16 << 10
	cfg.HandshakeTimeout = 2 * time.Second
	cfg.WriteTimeout = 2 * time.Second
	cfg.KeepAliveInterval = 50 * time.Millisecond
	cfg.IdleTimeout = 3 * time.Second
	cfg.ReconnectDeadline = 5 * time.Second
	cfg.CancelWait = time.Second
	cfg.MinBackoff = time.Millisecond
	cfg.MaxBackoff = 5 * time.Millisecond
	return cfg
}

// helperSpec launches this test binary as a deterministic testproc child.
func helperSpec(t *testing.T, mode string, args ...string) wire.Spec {
	t.Helper()
	argv := append([]string{os.Args[0], "-test.run=^TestHelperProcess$", "--", mode}, args...)
	return wire.Spec{Argv: argv, Cwd: t.TempDir()}
}

func dialTCP(t *testing.T, addr string) func(context.Context) (net.Conn, error) {
	t.Helper()
	return func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
}

func readReports(t *testing.T, path string) []testproc.Report {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read report: %v", err)
	}
	var out []testproc.Report
	for _, line := range bytes.Split(b, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var r testproc.Report
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatalf("parse report line %q: %v", line, err)
		}
		out = append(out, r)
	}
	return out
}

func checkReport(t *testing.T, reports []testproc.Report, wantSHA string, wantLen uint64) {
	t.Helper()
	starts, done := 0, (*testproc.Report)(nil)
	for i := range reports {
		switch reports[i].Event {
		case "start":
			starts++
		case "done":
			done = &reports[i]
		}
	}
	if starts != 1 {
		t.Fatalf("child start lines = %d, want exactly 1", starts)
	}
	if done == nil {
		t.Fatal("child never reported a done line")
	}
	if done.Error != "" || !done.Match {
		t.Fatalf("child verification failed: %+v", *done)
	}
	if done.Length != wantLen {
		t.Fatalf("child input length = %d, want %d", done.Length, wantLen)
	}
	if done.SHA256 != wantSHA {
		t.Fatalf("child input sha = %s, want %s", done.SHA256, wantSHA)
	}
}

// TestReconnectMidStreamKeepsExactInput cuts the first connection in the middle
// of an input DATA frame. The child must still receive one exact copy.
func TestReconnectMidStreamKeepsExactInput(t *testing.T) {
	t.Setenv("RELAYEXEC_HELPER", "1")
	_, addr := brokerWith(t, nil)
	const total = 1 << 20
	const seed = 7
	report := filepath.Join(t.TempDir(), "report.jsonl")

	var mu sync.Mutex
	var events []fault.Event
	var dials int32
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		if atomic.AddInt32(&dials, 1) == 1 {
			return fault.New(conn, fault.Config{
				CutAfterClientToBroker: 300 << 10,
				OnFault: func(e fault.Event) {
					mu.Lock()
					events = append(events, e)
					mu.Unlock()
				},
			}), nil
		}
		return conn, nil
	}
	c, err := client.New(fastClientConfig(), dial)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errb bytes.Buffer
	spec := helperSpec(t, "sink", "--seed", strconv.Itoa(seed),
		"--expect-length", strconv.Itoa(total), "--report", report)
	res, err := c.Run(ctx, spec, testproc.NewHashingReader(seed, total), &out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (result %+v stderr %q)", err, res, errb.String())
	}
	want, _ := testproc.Sum(seed, total)
	checkReport(t, readReports(t, report), want, total)

	if res.StartCount != 1 {
		t.Fatalf("start count = %d, want 1", res.StartCount)
	}
	if res.Reconnects < 1 {
		t.Fatalf("reconnects = %d, want at least 1", res.Reconnects)
	}
	if res.InputProduced != total || res.Stdin.Accepted != total || res.Stdin.Written != total {
		t.Fatalf("input accounting = produced %d accepted %d written %d, want %d",
			res.InputProduced, res.Stdin.Accepted, res.Stdin.Written, total)
	}
	if !res.Stdin.FinRecorded || !res.Stdin.PipeClosed {
		t.Fatalf("FIN state = %+v, want recorded and closed", res.Stdin)
	}
	mu.Lock()
	cuts := 0
	for _, e := range events {
		if e.Action == "cut" {
			cuts++
		}
	}
	mu.Unlock()
	if cuts != 1 {
		t.Fatalf("injected cuts = %d, want 1 (events %+v)", cuts, events)
	}
}

// TestLostAckSuppressesDuplicates drops a stdin ACK and then cuts the
// connection, forcing a retransmission the broker must trim.
func TestLostAckSuppressesDuplicates(t *testing.T) {
	t.Setenv("RELAYEXEC_HELPER", "1")
	_, addr := brokerWith(t, nil)
	const total = 512 << 10
	const seed = 11
	report := filepath.Join(t.TempDir(), "report.jsonl")

	var dials int32
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		if atomic.AddInt32(&dials, 1) == 1 {
			return fault.New(conn, fault.Config{
				DropBrokerToClient:     []fault.Drop{{Kind: wire.KindAck, Stream: wire.StreamStdin, Occurrence: 1}},
				CutAfterClientToBroker: 256 << 10,
			}), nil
		}
		return conn, nil
	}
	c, err := client.New(fastClientConfig(), dial)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errb bytes.Buffer
	spec := helperSpec(t, "sink", "--seed", strconv.Itoa(seed),
		"--expect-length", strconv.Itoa(total), "--report", report)
	res, err := c.Run(ctx, spec, testproc.NewHashingReader(seed, total), &out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (%+v)", err, res)
	}
	want, _ := testproc.Sum(seed, total)
	checkReport(t, readReports(t, report), want, total)
	if res.Stdin.Written != total || res.Stdin.Accepted != total {
		t.Fatalf("input accounting = %+v, want %d", res.Stdin, total)
	}
	if res.StartCount != 1 {
		t.Fatalf("start count = %d, want 1", res.StartCount)
	}
}

// TestLostFinAckStillCompletes drops the only FIN_ACK; the broker's terminal
// record still carries the final input state.
func TestLostFinAckStillCompletes(t *testing.T) {
	t.Setenv("RELAYEXEC_HELPER", "1")
	_, addr := brokerWith(t, nil)
	const total = 128 << 10
	const seed = 13
	report := filepath.Join(t.TempDir(), "report.jsonl")

	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		return fault.New(conn, fault.Config{
			DropBrokerToClient: []fault.Drop{{Kind: wire.KindFinAck, Stream: wire.StreamStdin, Occurrence: 1}},
		}), nil
	}
	c, err := client.New(fastClientConfig(), dial)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errb bytes.Buffer
	spec := helperSpec(t, "sink", "--seed", strconv.Itoa(seed),
		"--expect-length", strconv.Itoa(total), "--report", report)
	res, err := c.Run(ctx, spec, testproc.NewHashingReader(seed, total), &out, &errb)
	if err != nil {
		t.Fatalf("Run: %v (%+v)", err, res)
	}
	want, _ := testproc.Sum(seed, total)
	checkReport(t, readReports(t, report), want, total)
	if !res.Stdin.FinRecorded || !res.Stdin.PipeClosed {
		t.Fatalf("FIN state = %+v, want recorded and closed", res.Stdin)
	}
	if !res.OutputComplete {
		t.Fatal("output was not complete")
	}
}

type hashWriter struct{ h hash.Hash }

func (w hashWriter) Write(p []byte) (int, error) { return w.h.Write(p) }

// TestOutputReplayAfterDisconnect cuts the broker-to-client stream in the
// middle of output and verifies both streams arrive exactly once.
func TestOutputReplayAfterDisconnect(t *testing.T) {
	t.Setenv("RELAYEXEC_HELPER", "1")
	_, addr := brokerWith(t, nil)
	const seed = 21
	const outTotal = 2 << 20
	const errTotal = 512 << 10
	report := filepath.Join(t.TempDir(), "report.jsonl")

	var dials int32
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		if atomic.AddInt32(&dials, 1) == 1 {
			return fault.New(conn, fault.Config{
				CutAfterBrokerToClient: 200 << 10,
			}), nil
		}
		return conn, nil
	}
	c, err := client.New(fastClientConfig(), dial)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	outH, errH := sha256.New(), sha256.New()
	spec := helperSpec(t, "mixed", "--seed", strconv.Itoa(seed),
		"--stdin-length", "0",
		"--stdout-bytes", strconv.Itoa(outTotal),
		"--stderr-bytes", strconv.Itoa(errTotal),
		"--report", report)
	res, err := c.Run(ctx, spec, strings.NewReader(""),
		hashWriter{outH}, hashWriter{errH})
	if err != nil {
		t.Fatalf("Run: %v (%+v)", err, res)
	}
	wantOut, _ := testproc.Sum(seed^testproc.StdoutSeed, outTotal)
	wantErr, _ := testproc.Sum(seed^testproc.StderrSeed, errTotal)
	gotOut := fmt.Sprintf("%x", outH.Sum(nil))
	gotErr := fmt.Sprintf("%x", errH.Sum(nil))
	if gotOut != wantOut {
		t.Fatalf("stdout sha = %s, want %s (delivered %d)", gotOut, wantOut, res.DeliveredStdout)
	}
	if gotErr != wantErr {
		t.Fatalf("stderr sha = %s, want %s (delivered %d)", gotErr, wantErr, res.DeliveredStderr)
	}
	if res.DeliveredStdout != outTotal || res.DeliveredStderr != errTotal {
		t.Fatalf("delivered = %d/%d, want %d/%d",
			res.DeliveredStdout, res.DeliveredStderr, outTotal, errTotal)
	}
	if res.Reconnects < 1 || res.StartCount != 1 {
		t.Fatalf("reconnects=%d start=%d, want >=1 and 1", res.Reconnects, res.StartCount)
	}
	if !res.OutputComplete {
		t.Fatal("output was not complete")
	}
}

// TestBrokerInstanceChangeIsUnknownOutcome replaces the broker after a cut.
// The client must refuse to resume against a new instance.
func TestBrokerInstanceChangeIsUnknownOutcome(t *testing.T) {
	t.Setenv("RELAYEXEC_HELPER", "1")
	b1, addr := brokerWith(t, nil)
	const total = 4 << 20
	const seed = 31

	var dials int32
	var switched int32
	var b2 *session.Broker
	var b2ln net.Listener
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		switch atomic.AddInt32(&dials, 1) {
		case 1:
			conn, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return fault.New(conn, fault.Config{CutAfterClientToBroker: 128 << 10}), nil
		default:
			if atomic.CompareAndSwapInt32(&switched, 0, 1) {
				_ = b1.Close()
				var err error
				b2ln, addr, err = session.ListenTCP(addr)
				if err != nil {
					t.Errorf("restart listener: %v", err)
					return nil, err
				}
				b2, err = session.NewBroker(session.DefaultConfig())
				if err != nil {
					t.Errorf("restart broker: %v", err)
					return nil, err
				}
				go func() { _ = b2.Serve(b2ln) }()
				return nil, errors.New("broker restarting")
			}
			return d.DialContext(ctx, "tcp", addr)
		}
	}
	t.Cleanup(func() {
		if b2 != nil {
			_ = b2.Close()
		}
	})
	c, err := client.New(fastClientConfig(), dial)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := c.Run(ctx, helperSpec(t, "sink", "--seed", strconv.Itoa(seed)), testproc.NewHashingReader(seed, total), nil, nil)
	if err == nil {
		t.Fatalf("expected an unknown-outcome error, got result %+v", res)
	}
	var ce *client.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error type = %T (%v), want *client.Error", err, err)
	}
	if !ce.Unknown || ce.Code != wire.CodeUnknownOutcome {
		t.Fatalf("error = %+v, want unknown_outcome with Unknown=true", ce)
	}
	if res.StartCount != 1 {
		t.Fatalf("start count = %d, want 1", res.StartCount)
	}
}
