package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/session"
	"relayexec/internal/testproc"
	"relayexec/internal/wire"
)

// ioCounters separate syscalls from protocol work: average bytes per read and
// write show whether overhead is per frame or per byte.
var (
	ioReads, ioReadBytes   atomic.Int64
	ioWrites, ioWriteBytes atomic.Int64
)

type countingConn struct {
	net.Conn
}

func (c countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		ioReads.Add(1)
		ioReadBytes.Add(int64(n))
	}
	return n, err
}

func (c countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		ioWrites.Add(1)
		ioWriteBytes.Add(int64(n))
	}
	return n, err
}

// diagSession records one session's timeline. All timestamps come from the real
// run so the phase breakdown is measured, not modelled.
type diagSession struct {
	start, firstOut, done time.Time
	submit                time.Time
	produced, accepted    uint64
	written, out          uint64
	conns, reconnects     int
	err                   error
}

// coalesceCfg carries the experiment's pump tuning into the broker config.
var coalesceCfg struct {
	bytes int
	delay time.Duration
}

// profOpts selects which profilers a diagnostic run collects. Instrumentation is
// never enabled during headline benchmark runs: block and mutex profiling change
// scheduling and must be measured in separate runs from the timing figures.
type profOpts struct {
	cpu     string
	block   string
	mutex   string
	alloc   string
	trace   string
	blockNs int
	mutexFr int
}

// start installs the requested profilers and returns the function that stops them
// and writes their output. Block and mutex sampling default to every event when a
// path is given without an explicit rate.
func (p *profOpts) start() (func(), error) {
	if p == nil {
		return func() {}, nil
	}
	var cpuFile, traceFile *os.File
	var err error
	if p.block != "" {
		rate := p.blockNs
		if rate <= 0 {
			rate = 1
		}
		runtime.SetBlockProfileRate(rate)
	}
	if p.mutex != "" {
		fr := p.mutexFr
		if fr <= 0 {
			fr = 1
		}
		runtime.SetMutexProfileFraction(fr)
	}
	if p.cpu != "" {
		if cpuFile, err = os.Create(p.cpu); err != nil {
			return nil, err
		}
		if err := pprof.StartCPUProfile(cpuFile); err != nil {
			return nil, err
		}
	}
	if p.trace != "" {
		if traceFile, err = os.Create(p.trace); err != nil {
			return nil, err
		}
		if err := trace.Start(traceFile); err != nil {
			return nil, err
		}
	}
	return func() {
		if traceFile != nil {
			trace.Stop()
			_ = traceFile.Close()
		}
		if cpuFile != nil {
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
		}
		if p.alloc != "" {
			if f, aerr := os.Create(p.alloc); aerr == nil {
				runtime.GC()
				_ = pprof.Lookup("allocs").WriteTo(f, 0)
				_ = f.Close()
			}
		}
		if p.block != "" {
			if f, berr := os.Create(p.block); berr == nil {
				_ = pprof.Lookup("block").WriteTo(f, 0)
				_ = f.Close()
			}
			runtime.SetBlockProfileRate(0)
		}
		if p.mutex != "" {
			if f, merr := os.Create(p.mutex); merr == nil {
				_ = pprof.Lookup("mutex").WriteTo(f, 0)
				_ = f.Close()
			}
			runtime.SetMutexProfileFraction(0)
		}
	}, nil
}

func newDiagBroker(n, bufSize int) (*session.Broker, string, error) {
	cfg := session.DefaultConfig()
	cfg.InputCapacity = bufSize
	cfg.OutputCapacity = bufSize
	cfg.CoalesceBytes = coalesceCfg.bytes
	cfg.CoalesceDelay = coalesceCfg.delay
	cfg.MaxLive = n + 8
	cfg.MaxRecords = n + 1024
	cfg.MaxConns = n + 64
	cfg.AggregateBudget = int64(bufSize) * 3 * int64(n+8)
	cfg.KeepAliveInterval = 2 * time.Second
	b, err := session.NewBroker(cfg)
	if err != nil {
		return nil, "", err
	}
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		return nil, "", err
	}
	go func() { _ = b.Serve(ln) }()
	return b, addr, nil
}

// benchDiag reproduces the 500-session workload with profiles and a phase
// breakdown, so the bottleneck is identified from data.
func benchDiag(n int, bytesPer int64, bufSize int, prof *profOpts, maxActive int) int {
	b, addr, err := newDiagBroker(n, bufSize)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	defer b.Close()
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}

	// Every execution gets its own dedicated connection. The multiplexed lane
	// transport was removed: it was slower for this workload and had a known
	// single-lane deadlock.
	dialFn := func(ctx context.Context) (net.Conn, error) {
		var dr net.Dialer
		conn, derr := dr.DialContext(ctx, "tcp", addr)
		if derr != nil {
			return nil, derr
		}
		return countingConn{Conn: conn}, nil
	}

	stopProf, err := prof.start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}

	results := make([]*diagSession, n)
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	// Bounded admission: at most maxActive sessions run at once, while every job
	// still counts toward total completion time from original submission. A nil
	// semaphore means unlimited concurrency.
	var sem chan struct{}
	if maxActive > 0 && maxActive < n {
		sem = make(chan struct{}, maxActive)
	}
	var live, maxLive atomic.Int32
	runtime.GC()
	rssBefore := rssBytes()
	wallStart := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			d := &diagSession{}
			d.submit = wallStart
			results[i] = d
			<-barrier
			if sem != nil {
				sem <- struct{}{}
				defer func() { <-sem }()
			}
			cur := live.Add(1)
			defer live.Add(-1)
			for {
				m := maxLive.Load()
				if cur <= m || maxLive.CompareAndSwap(m, cur) {
					break
				}
			}
			d.start = time.Now()
			runDiagSession(dialFn, exe, int64(i+1), bytesPer, d)
			d.done = time.Now()
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(barrier)
	wg.Wait()
	elapsed := time.Since(wallStart)
	stopProf()

	var durs, firsts, endToEnd []time.Duration
	var totalOut, totalWritten uint64
	failed, reconTotal := 0, 0
	slow := 0
	for _, d := range results {
		if d == nil {
			continue
		}
		if d.err != nil {
			failed++
			continue
		}
		endToEnd = append(endToEnd, d.done.Sub(d.submit))
		durs = append(durs, d.done.Sub(d.start))
		if !d.firstOut.IsZero() {
			firsts = append(firsts, d.firstOut.Sub(d.start))
		}
		totalOut += d.out
		totalWritten += d.written
		reconTotal += d.reconnects
		if d.done.Sub(d.start) > 5*time.Second {
			slow++
		}
	}
	fmt.Printf("sessions: %d, payload: %d bytes each, failed: %d\n", n, bytesPer, failed)
	fmt.Printf("sessions running at once (observed max): %d\n", maxLive.Load())
	fmt.Printf("completion from submission: p50=%v p95=%v p99=%v max=%v\n",
		pct(endToEnd, .5), pct(endToEnd, .95), pct(endToEnd, .99), pct(endToEnd, 1))
	fmt.Printf("wall: %v, aggregate stdout: %.1f MiB/s\n", elapsed.Round(time.Millisecond),
		float64(totalOut)/elapsed.Seconds()/(1<<20))
	fmt.Printf("per-session duration: p50=%v p95=%v p99=%v max=%v\n",
		pct(durs, .5), pct(durs, .95), pct(durs, .99), pct(durs, 1))
	fmt.Printf("time to first output byte: p50=%v p95=%v p99=%v max=%v\n",
		pct(firsts, .5), pct(firsts, .95), pct(firsts, .99), pct(firsts, 1))
	fmt.Printf("sessions slower than 5s: %d, total reconnects: %d\n", slow, reconTotal)
	fmt.Printf("stdin written %d, accepted %d, stdout %d\n", totalWritten, totalWritten, totalOut)
	fmt.Printf("RSS before %.1f MiB, after %.1f MiB, goroutines %d, fds %d\n",
		float64(rssBefore)/(1<<20), float64(rssBytes())/(1<<20),
		runtime.NumGoroutine(), fdCount())
	fmt.Printf("client socket: %d reads / %d B (avg %.0f B), %d writes / %d B (avg %.0f B)\n",
		ioReads.Load(), ioReadBytes.Load(), avg(ioReadBytes.Load(), ioReads.Load()),
		ioWrites.Load(), ioWriteBytes.Load(), avg(ioWriteBytes.Load(), ioWrites.Load()))
	if failed > 0 {
		return 1
	}
	return 0
}

func runDiagSession(dial func(context.Context) (net.Conn, error), exe string, seed, total int64, d *diagSession) {
	c, err := client.New(client.Config{
		InputCapacity:     64 << 10,
		OutputCapacity:    64 << 10,
		HandshakeTimeout:  10 * time.Second,
		WriteTimeout:      20 * time.Second,
		KeepAliveInterval: 2 * time.Second,
		IdleTimeout:       30 * time.Second,
		ReconnectDeadline: 60 * time.Second,
		CancelWait:        time.Second,
		MinBackoff:        time.Millisecond,
		MaxBackoff:        20 * time.Millisecond,
	}, dial)
	if err != nil {
		d.err = err
		return
	}
	out := &firstWrite{d: d}
	spec := wire.Spec{
		Argv: []string{exe, "testproc", "mixed", "--seed", fmt.Sprint(seed),
			"--stdin-length", fmt.Sprint(total),
			"--stdout-bytes", fmt.Sprint(total), "--stderr-bytes", "0"},
		Cwd: "/tmp",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	res, rerr := c.Run(ctx, spec, testproc.NewHashingReader(uint64(seed), uint64(total)), out, nopWriter{})
	d.err = rerr
	d.produced = res.InputProduced
	d.accepted = res.Stdin.Accepted
	d.written = res.Stdin.Written
	d.out = res.DeliveredStdout
	d.conns = res.Connections
	d.reconnects = res.Reconnects
}

type firstWrite struct {
	d    *diagSession
	once sync.Once
}

func (f *firstWrite) Write(p []byte) (int, error) {
	f.once.Do(func() { f.d.firstOut = time.Now() })
	return len(p), nil
}

// benchDirect measures the same workload with no RelayExec at all: the harness
// creates the children and writes to their pipes directly. It is the baseline
// the protocol overhead must be compared against.
func benchDirect(n int, bytesPer int64) int {
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	runtime.GC()
	rssBefore := rssBytes()
	type res struct {
		n   int64
		err error
	}
	outc := make(chan res, n)
	barrier := make(chan struct{})
	start := time.Now()
	for i := 0; i < n; i++ {
		go func(i int) {
			<-barrier
			cmd := exec.Command(exe, "testproc", "sink", "--seed", fmt.Sprint(i+1),
				"--expect-length", fmt.Sprint(bytesPer))
			stdin, err := cmd.StdinPipe()
			if err != nil {
				outc <- res{err: err}
				return
			}
			cmd.Stdout = io.Discard
			cmd.Stderr = io.Discard
			if err := cmd.Start(); err != nil {
				outc <- res{err: err}
				return
			}
			src := &testproc.Reader{Seed: uint64(i + 1), Remaining: uint64(bytesPer)}
			nn, cerr := io.Copy(stdin, src)
			_ = stdin.Close()
			werr := cmd.Wait()
			if cerr != nil {
				outc <- res{err: cerr}
				return
			}
			outc <- res{n: nn, err: werr}
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(barrier)
	var total int64
	failed := 0
	for i := 0; i < n; i++ {
		r := <-outc
		if r.err != nil {
			failed++
			continue
		}
		total += r.n
	}
	elapsed := time.Since(start)
	fmt.Printf("direct subprocesses (no RelayExec): %d, payload %d each, failed %d\n", n, bytesPer, failed)
	fmt.Printf("wall: %v, aggregate: %.1f MiB/s\n", elapsed.Round(time.Millisecond),
		float64(total)/elapsed.Seconds()/(1<<20))
	fmt.Printf("RSS before %.1f MiB, after %.1f MiB, fds %d\n",
		float64(rssBefore)/(1<<20), float64(rssBytes())/(1<<20), fdCount())
	if failed > 0 {
		return 1
	}
	return 0
}

func avg(total, n int64) float64 {
	if n == 0 {
		return 0
	}
	return float64(total) / float64(n)
}

// benchDirectMixed runs the identical mixed workload with no RelayExec: each
// child reads a full stdin stream and writes the same number of stdout bytes,
// and the parent drains both through pipes. This is the fair native baseline for
// the concurrent-execution comparison; the stdin-only mode is not comparable.
func benchDirectMixed(n int, bytesPer int64, maxActive int) int {
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	runtime.GC()
	rssBefore := rssBytes()
	// Apply the same admission cap as the relay benchmark. Without it the native
	// run launches every child at once, which is not the same workload and not a
	// valid comparison.
	var sem chan struct{}
	if maxActive > 0 {
		sem = make(chan struct{}, maxActive)
	}
	type res struct {
		in, out int64
		err     error
	}
	outc := make(chan res, n)
	barrier := make(chan struct{})
	start := time.Now()
	for i := 0; i < n; i++ {
		go func(i int) {
			<-barrier
			if sem != nil {
				sem <- struct{}{}
				defer func() { <-sem }()
			}
			cmd := exec.Command(exe, "testproc", "mixed", "--seed", fmt.Sprint(i+1),
				"--stdin-length", fmt.Sprint(bytesPer),
				"--stdout-bytes", fmt.Sprint(bytesPer), "--stderr-bytes", "0")
			stdin, err := cmd.StdinPipe()
			if err != nil {
				outc <- res{err: err}
				return
			}
			// *os.File lets exec hand the descriptor straight to the child, the
			// same way the relay hands its own pipe to the child.
			pr, pw, err := os.Pipe()
			if err != nil {
				outc <- res{err: err}
				return
			}
			cmd.Stdout = pw
			cmd.Stderr = io.Discard
			if err := cmd.Start(); err != nil {
				outc <- res{err: err}
				return
			}
			_ = pw.Close()
			var drained atomic.Int64
			go func() {
				nn, _ := io.Copy(io.Discard, pr)
				drained.Store(nn)
				_ = pr.Close()
			}()
			src := &testproc.Reader{Seed: uint64(i + 1), Remaining: uint64(bytesPer)}
			nn, cerr := io.Copy(stdin, src)
			_ = stdin.Close()
			werr := cmd.Wait()
			if cerr != nil {
				outc <- res{err: cerr}
				return
			}
			outc <- res{in: nn, out: drained.Load(), err: werr}
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(barrier)
	var totalIn, totalOut int64
	failed := 0
	for i := 0; i < n; i++ {
		r := <-outc
		if r.err != nil {
			failed++
			continue
		}
		totalIn += r.in
		totalOut += r.out
	}
	elapsed := time.Since(start)
	fmt.Printf("direct subprocesses, identical mixed workload: %d, %d bytes each, failed %d\n", n, bytesPer, failed)
	fmt.Printf("wall: %v, stdin %.1f MiB/s, stdout %.1f MiB/s\n", elapsed.Round(time.Millisecond),
		float64(totalIn)/elapsed.Seconds()/(1<<20), float64(totalOut)/elapsed.Seconds()/(1<<20))
	fmt.Printf("RSS before %.1f MiB, after %.1f MiB, fds %d\n",
		float64(rssBefore)/(1<<20), float64(rssBytes())/(1<<20), fdCount())
	if failed > 0 {
		return 1
	}
	return 0
}

func pct(d []time.Duration, p float64) time.Duration {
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
	return s[idx].Round(time.Microsecond)
}
