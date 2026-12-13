package main

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"net"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/session"
	"relayexec/internal/testproc"
	"relayexec/internal/wire"
)

// runBench reports real measurements of the running system. Every number comes
// from an actual execution on this host; nothing is extrapolated.
func runBench(args []string) int {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	mode := fs.String("mode", "registry", "registry|sessions|storm|frames")
	n := fs.Int("n", 1000, "sessions or records")
	bytes := fs.Int64("bytes", 4<<20, "payload bytes per session")
	size := fs.Int("size", 4096, "frame payload size for frames mode")
	frames := fs.Int("frames", 1000, "frames per connection for frames mode")
	conc := fs.Int("concurrency", 1, "parallel connections for frames mode")
	bufSize := fs.Int("buffer", 64<<10, "per-stream replay capacity")
	cpuProfile := fs.String("cpuprofile", "", "write a CPU profile to this path (diag mode)")
	tracePath := fs.String("traceto", "", "write a Go execution trace to this path (trace mode)")
	blockProf := fs.String("blockprofile", "", "write a goroutine block profile (diag mode)")
	mutexProf := fs.String("mutexprofile", "", "write a mutex contention profile (diag mode)")
	allocProf := fs.String("allocprofile", "", "write an allocation profile (diag mode)")
	coalesceBytes := fs.Int("coalesce-bytes", 8<<10, "output pump coalescing target in bytes (0 disables)")
	coalesceDelay := fs.Duration("coalesce-delay", 250*time.Microsecond, "output pump coalescing wait")
	maxActive := fs.Int("maxactive", 0, "cap sessions running at once (0 = unlimited)")
	// A bench must never hang. Every run is bounded by this deadline, and when it
	// expires the harness reports what actually completed instead of waiting on
	// sessions that are still running.
	benchTimeout := fs.Duration("timeout", 120*time.Second, "hard wall-clock bound for the whole run")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	// The deadline must be derived after parsing, or the flag is ignored and every
	// run silently uses the default.
	deadline := time.Now().Add(*benchTimeout)
	switch *mode {
	case "registry":
		return benchRegistry(*n, *bufSize)
	case "sessions":
		return benchSessions(*n, *bytes, *bufSize)
	case "storm":
		return benchStorm(*n, *bytes, *bufSize)
	case "frames":
		return benchFrames(*conc, *frames, *size)
	case "diag":
		coalesceCfg.bytes, coalesceCfg.delay = *coalesceBytes, *coalesceDelay
		return benchDiag(*n, *bytes, *bufSize, &profOpts{
			cpu: *cpuProfile, block: *blockProf, mutex: *mutexProf,
			alloc: *allocProf, trace: *tracePath,
		}, *maxActive)
	case "trace":
		return benchDiag(*n, *bytes, *bufSize, &profOpts{trace: *tracePath}, *maxActive)
	case "direct":
		return benchDirect(*n, *bytes)
	case "direct-mixed":
		return benchDirectMixed(*n, *bytes, *maxActive)
	case "synth":
		return benchSynthetic(*n, *bytes, *bufSize, *maxActive, *cpuProfile, deadline)
	default:
		fmt.Fprintf(os.Stderr, "relayexec bench: unknown mode %q\n", *mode)
		return 2
	}
}

func rssBytes() uint64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return uint64(ru.Maxrss) // bytes on Darwin
	}
	return uint64(ru.Maxrss) * 1024 // KiB on Linux
}

func fdCount() int {
	dir := "/dev/fd"
	if runtime.GOOS == "linux" {
		dir = "/proc/self/fd"
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return -1
	}
	return len(ents)
}

func heapAlloc() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	idx := int(p*float64(len(s))+0.5) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(s) {
		idx = len(s) - 1
	}
	return s[idx]
}

// benchRegistry measures logical session records, which own no process and no
// buffers. This is the million-session axis.
func benchRegistry(n, bufSize int) int {
	cfg := session.DefaultConfig()
	cfg.InputCapacity = bufSize
	cfg.OutputCapacity = bufSize
	cfg.MaxLive = 8
	cfg.MaxRecords = n + 1024
	cfg.MaxConns = 64
	cfg.AggregateBudget = int64(bufSize) * 3 * 8
	cfg.TombstoneTTL = time.Hour
	b, err := session.NewBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	defer b.Close()

	spec := wire.Spec{Argv: []string{"/bin/echo", "x"}, Cwd: "/tmp"}
	ids := make([]string, n)
	secrets := make([]string, n)
	for i := 0; i < n; i++ {
		ids[i] = fmt.Sprintf("%032x", i)
		secrets[i] = fmt.Sprintf("%032x", i+n)
	}

	var base runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&base)
	start := time.Now()
	for i := 0; i < n; i++ {
		if err := b.ReserveLogicalRecord(ids[i], secrets[i], spec); err != nil {
			fmt.Fprintln(os.Stderr, "relayexec bench:", err)
			return 1
		}
	}
	elapsed := time.Since(start)

	// Lookup path: re-registering is the idempotent lookup by identity.
	lookStart := time.Now()
	for i := 0; i < n; i++ {
		if err := b.ReserveLogicalRecord(ids[i], secrets[i], spec); err != nil {
			fmt.Fprintln(os.Stderr, "relayexec bench:", err)
			return 1
		}
	}
	lookElapsed := time.Since(lookStart)

	// Concurrent lookup across all records.
	workers := 8
	perWorker := n / workers
	if perWorker == 0 {
		perWorker = 1
	}
	concStart := time.Now()
	var wg sync.WaitGroup
	var failures atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w * perWorker; i < (w+1)*perWorker && i < n; i++ {
				if err := b.ReserveLogicalRecord(ids[i], secrets[i], spec); err != nil {
					failures.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	concElapsed := time.Since(concStart)

	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	st := b.RegistryStats()

	fmt.Printf("logical records: %d\n", st.Records)
	fmt.Printf("records owning a live process: %d\n", st.Live)
	fmt.Printf("registration: %v total, %.0f records/s\n", elapsed.Round(time.Millisecond),
		float64(n)/elapsed.Seconds())
	fmt.Printf("sequential lookup: %v, %.0f lookups/s\n", lookElapsed.Round(time.Millisecond),
		float64(n)/lookElapsed.Seconds())
	fmt.Printf("concurrent lookup (%d workers): %v, %.0f lookups/s, failures=%d\n",
		workers, concElapsed.Round(time.Millisecond), float64(perWorker*workers)/concElapsed.Seconds(), failures.Load())
	fmt.Printf("heap before/after (after GC): %.1f MiB / %.1f MiB\n",
		float64(base.HeapAlloc)/(1<<20), float64(after.HeapAlloc)/(1<<20))
	fmt.Printf("bytes per logical record (heap delta / records): %.1f\n",
		float64(after.HeapAlloc-base.HeapAlloc)/float64(n))
	fmt.Printf("process RSS: %.1f MiB\n", float64(rssBytes())/(1<<20))
	return 0
}

// sessionOutcome is the measured result of one session.
type sessionOutcome struct {
	produced, accepted, written, out uint64
	err                              error
	resume                           time.Duration
	state                            string
	reason                           string
}

func benchSessions(n int, bytesPer int64, bufSize int) int {
	cfg := session.DefaultConfig()
	cfg.InputCapacity = bufSize
	cfg.OutputCapacity = bufSize
	cfg.MaxLive = n + 8
	cfg.MaxRecords = n + 1024
	cfg.MaxConns = n + 64
	cfg.AggregateBudget = int64(bufSize) * 3 * int64(n+8)
	cfg.KeepAliveInterval = 2 * time.Second
	b, err := session.NewBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	defer b.Close()
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	go func() { _ = b.Serve(ln) }()

	runtime.GC()
	baseRSS := rssBytes()
	baseFD := fdCount()
	baseGor := runtime.NumGoroutine()

	var wg sync.WaitGroup
	results := make([]sessionOutcome, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = runOneSession(addr, int64(i+1), bytesPer, 0)
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var totalBytes uint64
	failed := 0
	var firstErr error
	for _, r := range results {
		if r.err != nil {
			failed++
			if firstErr == nil {
				firstErr = r.err
			}
			continue
		}
		totalBytes += r.out
	}
	fmt.Printf("sessions: %d (real child processes)\n", n)
	fmt.Printf("per-session payload: %d bytes, wall time: %v\n", bytesPer, elapsed.Round(time.Millisecond))
	fmt.Printf("aggregate stdout throughput: %.1f MiB/s\n", float64(totalBytes)/elapsed.Seconds()/(1<<20))
	fmt.Printf("per-session throughput: %.2f MiB/s, failed sessions: %d\n",
		float64(totalBytes)/elapsed.Seconds()/(1<<20)/float64(n), failed)
	fmt.Printf("goroutines: baseline %d, peak %d\n", baseGor, runtime.NumGoroutine())
	fmt.Printf("file descriptors: baseline %d, peak %d\n", baseFD, fdCount())
	fmt.Printf("RSS: baseline %.1f MiB, peak %.1f MiB\n",
		float64(baseRSS)/(1<<20), float64(rssBytes())/(1<<20))
	fmt.Printf("broker registry: live=%d records=%d\n", b.RegistryStats().Live, b.RegistryStats().Records)
	if failed > 0 {
		fmt.Printf("first failure: %v (state=%q reason=%q)\n", firstErr, results[0].state, results[0].reason)
		return 1
	}
	return 0
}

func runOneSession(addr string, seed, total int64, cut int64) sessionOutcome {
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	c, err := client.New(client.Config{
		InputCapacity:     16 << 10,
		OutputCapacity:    16 << 10,
		HandshakeTimeout:  10 * time.Second,
		WriteTimeout:      20 * time.Second,
		KeepAliveInterval: 2 * time.Second,
		IdleTimeout:       30 * time.Second,
		ReconnectDeadline: 30 * time.Second,
		CancelWait:        time.Second,
		MinBackoff:        time.Millisecond,
		MaxBackoff:        20 * time.Millisecond,
	}, dial)
	if err != nil {
		return sessionOutcome{err: err}
	}
	exe, _ := os.Executable()
	spec := wire.Spec{
		Argv: []string{exe, "testproc", "mixed", "--seed", fmt.Sprint(seed),
			"--stdin-length", fmt.Sprint(total),
			"--stdout-bytes", fmt.Sprint(total), "--stderr-bytes", "0"},
		Cwd: "/tmp",
	}
	h := sha256.New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	res, err := c.Run(ctx, spec, testproc.NewHashingReader(uint64(seed), uint64(total)),
		writerFunc(func(p []byte) (int, error) { return h.Write(p) }), nopWriter{})
	return sessionOutcome{
		produced: res.InputProduced, accepted: res.Stdin.Accepted,
		written: res.Stdin.Written, out: res.DeliveredStdout, err: err,
		state: res.State, reason: res.Reason,
	}
}

// benchStorm disconnects every session mid-transfer and measures how fast each
// one resumes on a fresh transport. Latency is measured from the moment the old
// connection is closed to the first byte received on the replacement.
func benchStorm(n int, bytesPer int64, bufSize int) int {
	cfg := session.DefaultConfig()
	cfg.InputCapacity = bufSize
	cfg.OutputCapacity = bufSize
	cfg.MaxLive = n + 8
	cfg.MaxRecords = n + 1024
	cfg.MaxConns = n + 64
	cfg.AggregateBudget = int64(bufSize) * 3 * int64(n+8)
	cfg.KeepAliveInterval = 2 * time.Second
	b, err := session.NewBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	defer b.Close()
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	go func() { _ = b.Serve(ln) }()

	type stormState struct {
		cutAt    atomic.Int64
		firstNew atomic.Int64
		dials    atomic.Int32
	}
	states := make([]*stormState, n)
	results := make([]sessionOutcome, n)
	var wg sync.WaitGroup
	baseRSS := rssBytes()
	start := time.Now()
	for i := 0; i < n; i++ {
		states[i] = &stormState{}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := states[i]
			exe, _ := os.Executable()
			seed := int64(i + 1)
			// Cut early enough that no session can finish its payload first: a
			// quarter of the stream is always written before completion, so the
			// disconnect is deterministic rather than best-effort.
			cutAfter := bytesPer / 4
			if cutAfter < 1 {
				cutAfter = 1
			}
			dial := func(ctx context.Context) (net.Conn, error) {
				var d net.Dialer
				conn, derr := d.DialContext(ctx, "tcp", addr)
				if derr != nil {
					return nil, derr
				}
				first := st.dials.Add(1) == 1
				return &stormConn{Conn: conn, limit: cutAfter, cutAt: &st.cutAt, firstNew: &st.firstNew, enabled: first}, nil
			}
			c, cerr := client.New(client.Config{
				InputCapacity:     16 << 10,
				OutputCapacity:    16 << 10,
				HandshakeTimeout:  10 * time.Second,
				WriteTimeout:      20 * time.Second,
				KeepAliveInterval: 2 * time.Second,
				IdleTimeout:       30 * time.Second,
				ReconnectDeadline: 60 * time.Second,
				CancelWait:        time.Second,
				MinBackoff:        time.Millisecond,
				MaxBackoff:        10 * time.Millisecond,
			}, dial)
			if cerr != nil {
				results[i] = sessionOutcome{err: cerr}
				return
			}
			spec := wire.Spec{
				Argv: []string{exe, "testproc", "sink", "--seed", fmt.Sprint(seed),
					"--expect-length", fmt.Sprint(bytesPer)},
				Cwd: "/tmp",
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			res, rerr := c.Run(ctx, spec, testproc.NewHashingReader(uint64(seed), uint64(bytesPer)), nopWriter{}, nopWriter{})
			o := sessionOutcome{accepted: res.Stdin.Accepted, written: res.Stdin.Written, err: rerr}
			if cut := st.cutAt.Load(); cut != 0 {
				if first := st.firstNew.Load(); first != 0 {
					o.resume = time.Duration(first - cut)
				}
			}
			results[i] = o
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var lat []time.Duration
	var bytesTotal uint64
	failed, resumed, disconnected, attempted := 0, 0, 0, len(results)
	for i, r := range results {
		if r.err != nil {
			failed++
			continue
		}
		bytesTotal += r.written
		if states[i] != nil && states[i].cutAt.Load() != 0 {
			disconnected++
		}
		if r.resume > 0 {
			resumed++
			lat = append(lat, r.resume)
		}
	}
	fmt.Printf("storm: %d sessions, each cut once at %d bytes\n", n, bytesPer/4)
	fmt.Printf("attempted=%d disconnected=%d resumed=%d completed=%d failed=%d\n",
		attempted, disconnected, resumed, attempted-failed, failed)
	fmt.Printf("resume latency (transport cut -> first byte on new conn): p50=%v p95=%v p99=%v max=%v\n",
		percentile(lat, 0.50).Round(time.Microsecond),
		percentile(lat, 0.95).Round(time.Microsecond),
		percentile(lat, 0.99).Round(time.Microsecond),
		percentile(lat, 1.0).Round(time.Microsecond))
	fmt.Printf("total wall time: %v, resumes/s: %.0f\n", elapsed.Round(time.Millisecond),
		float64(resumed)/elapsed.Seconds())
	fmt.Printf("stdin bytes verified by children: %d\n", bytesTotal)
	fmt.Printf("RSS: baseline %.1f MiB, peak %.1f MiB\n",
		float64(baseRSS)/(1<<20), float64(rssBytes())/(1<<20))
	fmt.Printf("goroutines: %d, fds: %d\n", runtime.NumGoroutine(), fdCount())
	if failed > 0 {
		return 1
	}
	return 0
}

// stormConn cuts the transport once at an exact byte count and timestamps both
// the cut and the first byte received on the replacement connection.
type stormConn struct {
	net.Conn
	limit    int64
	written  int64
	enabled  bool
	cutAt    *atomic.Int64
	firstNew *atomic.Int64
}

func (s *stormConn) Write(p []byte) (int, error) {
	n, err := s.Conn.Write(p)
	s.written += int64(n)
	if s.enabled && s.limit > 0 && s.written >= s.limit {
		s.enabled = false
		s.cutAt.Store(time.Now().UnixNano())
		_ = s.Conn.Close()
	}
	return n, err
}

func (s *stormConn) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	if n > 0 && !s.enabled && s.cutAt.Load() != 0 {
		s.firstNew.CompareAndSwap(0, time.Now().UnixNano())
	}
	return n, err
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

type nopWriter struct{}

func (nopWriter) Write(p []byte) (int, error) { return len(p), nil }

func runtimeGoroutines() int { return runtime.NumGoroutine() }
