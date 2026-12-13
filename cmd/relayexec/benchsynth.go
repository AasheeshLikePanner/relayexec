package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/session"
	"relayexec/internal/synthetic"
	"relayexec/internal/wire"
)

type synthResult struct {
	dur    time.Duration
	delOut uint64
	err    error
	conns  int
	// finished is stored after err and dur are written, so a reader that observes
	// it may safely read them even after the deadline cut the wait short.
	finished atomic.Bool
}

// benchSynthetic measures the production protocol over real TCP connections with
// process-free endpoints. No OS subprocess is created, so this isolates protocol,
// replay, credit and transport cost from child-process cost. Nothing measured
// here is reported as real subprocess execution.
func benchSynthetic(n int, bytesPer int64, bufSize, maxActive int, cpuPath string, deadline time.Time) int {
	if cpuPath != "" {
		f, err := os.Create(cpuPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "relayexec bench:", err)
			return 1
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			fmt.Fprintln(os.Stderr, "relayexec bench:", err)
			return 1
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}
	var st synthetic.Counters
	var counters wire.Counters
	wire.SetCounters(&counters)
	defer wire.SetCounters(nil)

	cfg := session.DefaultConfig()
	cfg.InputCapacity = bufSize
	cfg.OutputCapacity = bufSize
	cfg.MaxLive = n + 8
	cfg.MaxRecords = n + 1024
	cfg.MaxConns = n + 64
	cfg.AggregateBudget = int64(bufSize) * 3 * int64(n+8)
	cfg.KeepAliveInterval = 2 * time.Second
	cfg.Endpoint = synthetic.Factory(&st)

	b, err := session.NewBroker(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	// Broker shutdown is bounded as well. A graceful close waits for in-flight
	// executions and their detach grace, which would defeat the run deadline: the
	// harness has already reported, so it must be free to exit.
	defer func() {
		done := make(chan struct{})
		go func() {
			b.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			fmt.Fprintf(os.Stderr, "relayexec bench: broker close exceeded its 2s bound; exiting without waiting\n")
		}
	}()
	ln, addr, err := session.ListenTCP("")
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}
	go func() { _ = b.Serve(ln) }()

	// Every execution gets its own dedicated connection. The multiplexed lane
	// transport was removed: it was slower for the equivalent workload and had a
	// known single-lane deadlock.
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}

	// One deadline governs the whole run, so every session and every dial shares
	// the same bound instead of inheriting an unbounded wait.
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	results := make([]*synthResult, n)
	barrier := make(chan struct{})
	var sem chan struct{}
	if maxActive > 0 && maxActive < n {
		sem = make(chan struct{}, maxActive)
	}
	var live, maxLive atomic.Int32
	var wg sync.WaitGroup
	runtime.GC()
	rssBefore := rssBytes()
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := &synthResult{}
			results[i] = r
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
			r.err = runSyntheticSession(ctx, dial, int64(i+1), bytesPer, r)
			r.finished.Store(true)
			_ = cur
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(barrier)
	// Never wait indefinitely: if the deadline arrives first, report what actually
	// finished instead of blocking on sessions that are still running.
	waited := make(chan struct{})
	go func() {
		wg.Wait()
		close(waited)
	}()
	timedOut := false
	select {
	case <-waited:
	case <-ctx.Done():
		timedOut = true
	}
	elapsed := time.Since(start)

	var durs []time.Duration
	var delivered uint64
	failed := 0
	unfinished := 0
	firstErr := ""
	for _, r := range results {
		if r == nil {
			unfinished++
			failed++
			continue
		}
		if !r.finished.Load() {
			unfinished++
			failed++
			continue
		}
		if r.err != nil {
			failed++
			if firstErr == "" {
				firstErr = r.err.Error()
			}
			continue
		}
		durs = append(durs, r.dur)
		delivered += r.delOut
	}

	decoded := counters.DecodedData.Load() + counters.DecodedControl.Load()
	secs := elapsed.Seconds()
	completed := n - failed
	fmt.Printf("synthetic endpoints: %d sessions, %d bytes each, failed: %d\n", n, bytesPer, failed)
	fmt.Printf("completed: %d of %d, unfinished at deadline: %d\n", completed, n, unfinished)
	if timedOut {
		fmt.Printf("RESULT INCOMPLETE: run hit the %v wall-clock bound; figures below cover only finished sessions\n",
			deadline.Sub(start).Round(time.Millisecond))
	}
	if firstErr != "" {
		fmt.Printf("first failure: %s\n", firstErr)
	}
	fmt.Printf("sessions running at once (observed max): %d\n", maxLive.Load())
	fmt.Printf("wall: %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("protocol frames decoded: %d total (%.0f/s), data %d (%.0f/s), control %d (%.0f/s)\n",
		decoded, float64(decoded)/secs,
		counters.DecodedData.Load(), float64(counters.DecodedData.Load())/secs,
		counters.DecodedControl.Load(), float64(counters.DecodedControl.Load())/secs)
	if decoded > 0 {
		fmt.Printf("average decoded frame: %.0f bytes, decoded payload: %.1f MiB (%.1f MiB/s)\n",
			float64(counters.DecodedBytes.Load())/float64(decoded),
			float64(counters.DecodedBytes.Load())/(1<<20),
			float64(counters.DecodedBytes.Load())/secs/(1<<20))
	}
	fmt.Printf("payload throughput: %.1f MiB/s aggregate\n", float64(delivered)/secs/(1<<20))
	fmt.Printf("per-session duration: p50=%v p95=%v p99=%v max=%v\n",
		pct(durs, .5), pct(durs, .95), pct(durs, .99), pct(durs, 1))
	fmt.Printf("endpoints launched: %d (expected %d), stdin verified %d B, stdout %d B, mismatches %d, endpoint failures %d\n",
		st.Launches.Load(), n, st.StdinBytes.Load(), st.StdoutB.Load(), st.Mismatches.Load(), st.Failures.Load())
	fmt.Printf("RSS before %.1f MiB, after %.1f MiB, goroutines %d, fds %d\n",
		float64(rssBefore)/(1<<20), float64(rssBytes())/(1<<20),
		runtime.NumGoroutine(), fdCount())

	if failed > 0 || st.Launches.Load() != uint64(n) || st.Mismatches.Load() != 0 {
		return 1
	}
	return 0
}

func runSyntheticSession(parent context.Context, dial func(context.Context) (net.Conn, error), seed, bytesPer int64, r *synthResult) error {
	c, err := client.New(client.Config{
		InputCapacity:     64 << 10,
		OutputCapacity:    64 << 10,
		HandshakeTimeout:  20 * time.Second,
		WriteTimeout:      30 * time.Second,
		KeepAliveInterval: 2 * time.Second,
		IdleTimeout:       60 * time.Second,
		ReconnectDeadline: 60 * time.Second,
		CancelWait:        time.Second,
		MinBackoff:        time.Millisecond,
		MaxBackoff:        20 * time.Millisecond,
	}, dial)
	if err != nil {
		return err
	}
	spec := wire.Spec{
		Argv: []string{"synthetic",
			"--stdin-length", fmt.Sprint(bytesPer),
			"--stdout-bytes", fmt.Sprint(bytesPer),
			"--seed", fmt.Sprint(seed)},
		Cwd: "/tmp",
	}
	sink := &countSink{}
	// Bound the session by the shared deadline rather than a private fixed budget,
	// so the whole run stops when asked instead of outliving the harness.
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	start := time.Now()
	res, rerr := c.Run(ctx, spec, &synthetic.Reader{Seed: uint64(seed), Remaining: uint64(bytesPer)}, sink, nopWriter{})
	r.dur = time.Since(start)
	r.delOut = sink.n.Load()
	r.conns = res.Connections
	if rerr != nil {
		return rerr
	}
	if sink.n.Load() != uint64(bytesPer) {
		return fmt.Errorf("session %d delivered %d stdout bytes, want %d", seed, sink.n.Load(), bytesPer)
	}
	return nil
}

type countSink struct{ n atomic.Uint64 }

func (c *countSink) Write(p []byte) (int, error) {
	c.n.Add(uint64(len(p)))
	return len(p), nil
}
