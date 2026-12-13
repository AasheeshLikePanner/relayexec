// Command relayexec owns reconnectable non-interactive process pipes.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/fault"
	"relayexec/internal/session"
	"relayexec/internal/testproc"
	"relayexec/internal/wire"
)

// exitProtocol is used for protocol failures, unknown outcomes and signals so
// they cannot be confused with an ordinary child exit code.
const exitProtocol = 255

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	if len(args) == 0 {
		usage()
		return 2
	}
	switch args[0] {
	case "broker":
		return runBroker(args[1:])
	case "run":
		return runClient(args[1:])
	case "demo":
		return runDemo(args[1:])
	case "bench":
		return runBench(args[1:])
	case "bridge":
		return runBridge(args[1:])
	case "ssh-demo":
		return runSSHDemo(args[1:])
	case "testproc":
		return testproc.Main(args[1:])
	case "help", "-h", "--help":
		usage()
		return 0
	default:
		fmt.Fprintf(os.Stderr, "relayexec: unknown command %q\n", args[0])
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  relayexec broker --socket PATH
  relayexec run --socket PATH [--json] -- command [args...]
  relayexec demo [--bytes N] [--seed S] [--stdout-bytes N] [--stderr-bytes N] [--cut-after N]
  relayexec bridge --socket PATH
  relayexec ssh-demo --host H --known-hosts FILE --remote-binary PATH [--remote-socket PATH]
`)
}

func defaultSocket() string {
	if home, err := os.UserHomeDir(); err == nil {
		return filepath.Join(home, ".relayexec", "broker.sock")
	}
	return filepath.Join(os.TempDir(), "relayexec", "broker.sock")
}

func runBroker(args []string) int {
	fs := flag.NewFlagSet("broker", flag.ContinueOnError)
	socket := fs.String("socket", defaultSocket(), "unix socket path")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg := session.DefaultConfig()
	cfg.Logger = log.New(os.Stderr, "relayexec broker: ", log.LstdFlags|log.Lmicroseconds)
	b, err := session.NewBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec:", err)
		return 1
	}
	ln, err := session.ListenUnix(*socket)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec:", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() { serveErr <- b.Serve(ln) }()
	fmt.Fprintf(os.Stderr, "relayexec broker: listening on %s instance=%s\n", *socket, b.Instance())

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if err != nil && !errors.Is(err, session.ErrBrokerClosed) {
			fmt.Fprintln(os.Stderr, "relayexec broker:", err)
			_ = b.Close()
			return 1
		}
	}
	_ = b.Close()
	return 0
}

func runClient(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	socket := fs.String("socket", defaultSocket(), "unix socket path")
	jsonOut := fs.Bool("json", false, "write the structured result to stderr")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	argv := fs.Args()
	if len(argv) == 0 {
		fmt.Fprintln(os.Stderr, "relayexec run: command required after --")
		return 2
	}
	cwd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec:", err)
		return 1
	}
	c, err := client.New(client.DefaultConfig(), func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", *socket)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec:", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, runErr := c.Run(ctx, wire.Spec{Argv: argv, Cwd: cwd}, os.Stdin, os.Stdout, os.Stderr)
	if *jsonOut {
		enc := json.NewEncoder(os.Stderr)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
	}
	if runErr != nil {
		fmt.Fprintln(os.Stderr, "relayexec:", runErr)
		return exitProtocol
	}
	if res.Code != nil {
		if *res.Code < 0 || *res.Code > 255 {
			return exitProtocol
		}
		return *res.Code
	}
	if res.Signal != "" {
		fmt.Fprintf(os.Stderr, "relayexec: child terminated by signal %s\n", res.Signal)
		return exitProtocol
	}
	return 0
}

type faultClock struct {
	mu         sync.Mutex
	cut        time.Time
	nextDial   time.Time
	firstAfter time.Time
}

func (c *faultClock) markFault(e fault.Event) {
	if e.Action != "cut" {
		return
	}
	c.mu.Lock()
	if c.cut.IsZero() {
		c.cut = e.At
	}
	c.mu.Unlock()
}

func (c *faultClock) markDial() {
	now := time.Now()
	c.mu.Lock()
	if !c.cut.IsZero() && c.nextDial.IsZero() {
		c.nextDial = now
	}
	c.mu.Unlock()
}

func (c *faultClock) markWrite() {
	now := time.Now()
	c.mu.Lock()
	if !c.cut.IsZero() && c.firstAfter.IsZero() {
		c.firstAfter = now
	}
	c.mu.Unlock()
}

func (c *faultClock) recovery() (dial, output time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cut.IsZero() {
		return 0, 0
	}
	if !c.nextDial.IsZero() {
		dial = c.nextDial.Sub(c.cut)
	}
	if !c.firstAfter.IsZero() {
		output = c.firstAfter.Sub(c.cut)
	}
	return dial, output
}

type hashSink struct {
	h     hash.Hash
	clock *faultClock
}

func (s *hashSink) Write(p []byte) (int, error) {
	s.clock.markWrite()
	return s.h.Write(p)
}

func runDemo(args []string) int {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	total := fs.Int64("bytes", 100<<20, "stdin bytes to produce")
	seed := fs.Uint64("seed", 42, "deterministic stream seed")
	outBytes := fs.Int64("stdout-bytes", 8<<20, "child stdout bytes")
	errBytes := fs.Int64("stderr-bytes", 1<<20, "child stderr bytes")
	cutAfter := fs.Int64("cut-after", 5<<20, "cut the first connection after this many stdin bytes")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *total <= 0 || *outBytes < 0 || *errBytes < 0 {
		fmt.Fprintln(os.Stderr, "relayexec demo: invalid sizes")
		return 2
	}
	if *cutAfter < 0 {
		// Negative values disable fault injection for baseline runs.
	} else if *cutAfter == 0 || *cutAfter >= *total {
		*cutAfter = *total / 2
	}

	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec demo:", err)
		return 1
	}
	dir, err := os.MkdirTemp("", "relayexec-demo-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec demo:", err)
		return 1
	}
	defer os.RemoveAll(dir)
	reportPath := filepath.Join(dir, "child-report.jsonl")

	cfg := session.DefaultConfig()
	cfg.InputCapacity = 256 << 10
	cfg.OutputCapacity = 256 << 10
	cfg.Logger = log.New(io.Discard, "", 0)
	b, err := session.NewBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec demo:", err)
		return 1
	}
	defer b.Close()
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec demo:", err)
		return 1
	}
	go func() {
		if serr := b.Serve(ln); serr != nil && !errors.Is(serr, session.ErrBrokerClosed) {
			fmt.Fprintln(os.Stderr, "relayexec demo: serve:", serr)
		}
	}()

	spec := wire.Spec{
		Argv: []string{exe, "testproc", "mixed",
			"--seed", strconv.FormatUint(*seed, 10),
			"--stdin-length", strconv.FormatInt(*total, 10),
			"--stdout-bytes", strconv.FormatInt(*outBytes, 10),
			"--stderr-bytes", strconv.FormatInt(*errBytes, 10),
			"--report", reportPath,
		},
		Cwd: dir,
	}

	clock := &faultClock{}
	var dials int32
	var evMu sync.Mutex
	var eventLog []fault.Event
	var faultConns int32
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		clock.markDial()
		n := atomic.AddInt32(&dials, 1)
		if *cutAfter < 0 {
			return conn, nil
		}
		var fc fault.Config
		switch n {
		case 1:
			fc.CutAfterClientToBroker = *cutAfter
		case 2:
			if *outBytes <= 0 {
				return conn, nil
			}
			fc.DropBrokerToClient = []fault.Drop{{Kind: wire.KindFinAck, Occurrence: 1}}
			fc.CutAfterBrokerToClient = (*outBytes / 2) + 1
		default:
			return conn, nil
		}
		atomic.AddInt32(&faultConns, 1)
		fc.OnFault = func(e fault.Event) {
			clock.markFault(e)
			evMu.Lock()
			eventLog = append(eventLog, e)
			evMu.Unlock()
		}
		return fault.New(conn, fc), nil
	}

	c, err := client.New(client.Config{
		InputCapacity:     256 << 10,
		OutputCapacity:    64 << 10,
		HandshakeTimeout:  5 * time.Second,
		WriteTimeout:      10 * time.Second,
		KeepAliveInterval: 100 * time.Millisecond,
		IdleTimeout:       10 * time.Second,
		ReconnectDeadline: 30 * time.Second,
		CancelWait:        2 * time.Second,
		MinBackoff:        5 * time.Millisecond,
		MaxBackoff:        50 * time.Millisecond,
	}, dial)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec demo:", err)
		return 1
	}

	producer := testproc.NewHashingReader(*seed, uint64(*total))
	outSum, errSum := sha256.New(), sha256.New()
	start := time.Now()
	res, runErr := c.Run(context.Background(), spec, producer,
		&hashSink{h: outSum, clock: clock}, &hashSink{h: errSum, clock: clock})
	elapsed := time.Since(start)

	wantIn, _ := testproc.Sum(*seed, uint64(*total))
	wantOut, _ := testproc.Sum(*seed^testproc.StdoutSeed, uint64(*outBytes))
	wantErr, _ := testproc.Sum(*seed^testproc.StderrSeed, uint64(*errBytes))
	reports, reportErr := readReport(reportPath)
	starts := 0
	var childDone *testproc.Report
	for i := range reports {
		switch reports[i].Event {
		case "start":
			starts++
		case "done":
			childDone = &reports[i]
		}
	}
	gotOut := fmt.Sprintf("%x", outSum.Sum(nil))
	gotErr := fmt.Sprintf("%x", errSum.Sum(nil))
	dialLatency, outputLatency := clock.recovery()

	evMu.Lock()
	events := append([]fault.Event(nil), eventLog...)
	evMu.Unlock()

	fmt.Printf("transport: local TCP loopback %s\n", addr)
	fmt.Printf("fault seed: %d\n", *seed)
	fmt.Printf("child starts: %d (child report start lines: %d, report error: %v)\n", res.StartCount, starts, reportErr)
	fmt.Printf("stdin produced / accepted / written: %d / %d / %d\n",
		res.InputProduced, res.Stdin.Accepted, res.Stdin.Written)
	fmt.Printf("stdin sha256 client / child: %s / %s\n", wantIn, childHash(childDone))
	fmt.Printf("stdin verified by child: %v\n", childVerified(childDone, wantIn, uint64(*total)))
	if childDone != nil {
		fmt.Printf("child report: length=%d sha256=%s match=%v error=%q\n",
			childDone.Length, childDone.SHA256, childDone.Match, childDone.Error)
	}
	fmt.Printf("stdout delivered / expected: %d / %d (hash match: %v)\n", res.DeliveredStdout, *outBytes, gotOut == wantOut)
	fmt.Printf("stderr delivered / expected: %d / %d (hash match: %v)\n", res.DeliveredStderr, *errBytes, gotErr == wantErr)
	fmt.Printf("stdin FIN recorded / pipe closed: %v / %v\n", res.Stdin.FinRecorded, res.Stdin.PipeClosed)
	fmt.Printf("input failure: %q\n", res.Stdin.Failure)
	fmt.Printf("connections / attachments / reconnects: %d / %d / %d\n", res.Connections, res.Attachments, res.Reconnects)
	fmt.Printf("faulted connections: %d, injected events: %d\n", faultConns, len(events))
	for _, e := range events {
		fmt.Printf("  fault: %s %s %s offset=%d %s\n", e.Direction, e.Action, e.Kind, e.Offset, e.Detail)
	}
	fmt.Printf("reconnect dial latency after cut: %v\n", dialLatency)
	fmt.Printf("recovery to first new output byte: %v\n", outputLatency)
	fmt.Printf("configured buffers input/stdout/stderr: %d / %d / %d bytes\n",
		cfg.InputCapacity, cfg.OutputCapacity, cfg.OutputCapacity)
	fmt.Printf("wall time: %v (%.2f MiB/s on stdin)\n", elapsed.Round(time.Millisecond),
		float64(*total)/elapsed.Seconds()/(1<<20))
	fmt.Printf("exit: state=%s code=%v signal=%q output_complete=%v reason=%q\n",
		res.State, codeString(res.Code), res.Signal, res.OutputComplete, res.Reason)

	if runErr != nil {
		fmt.Fprintf(os.Stderr, "relayexec demo: %v\n", runErr)
		return 1
	}
	ok := res.StartCount == 1 && starts <= 1 &&
		res.InputProduced == uint64(*total) && res.Stdin.Accepted == uint64(*total) &&
		res.Stdin.Written == uint64(*total) && res.Stdin.FinRecorded && res.Stdin.PipeClosed &&
		childVerified(childDone, wantIn, uint64(*total)) &&
		res.DeliveredStdout == uint64(*outBytes) && gotOut == wantOut &&
		res.DeliveredStderr == uint64(*errBytes) && gotErr == wantErr &&
		res.OutputComplete
	if !ok {
		fmt.Println("verdict: FAILED (see mismatched fields above)")
		return 1
	}
	fmt.Println("verdict: all byte streams verified, one child launch")
	return 0
}

func childHash(r *testproc.Report) string {
	if r == nil {
		return ""
	}
	return r.SHA256
}

func childVerified(r *testproc.Report, want string, length uint64) bool {
	return r != nil && r.Match && r.Error == "" && r.SHA256 == want && r.Length == length
}

func codeString(code *int) string {
	if code == nil {
		return "none"
	}
	return strconv.Itoa(*code)
}

func readReport(path string) ([]testproc.Report, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []testproc.Report
	for _, line := range bytes.Split(b, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var r testproc.Report
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}
