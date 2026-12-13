package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/session"
	"relayexec/internal/testproc"
	"relayexec/internal/wire"
)

// chunkReader caps every Read so DATA frames land on an exact payload size.
type chunkReader struct {
	r   *testproc.Reader
	max int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(p) > c.max {
		p = p[:c.max]
	}
	return c.r.Read(p)
}

// benchFrames measures complete protocol processing over real TCP connections
// with real child processes. Codec-only capacity is reported separately by the
// Go benchmarks in internal/wire.
func benchFrames(conc, frames, size int) int {
	if size <= 0 || frames <= 0 || conc <= 0 {
		fmt.Fprintln(os.Stderr, "relayexec bench: frames mode needs positive concurrency/frames/size")
		return 2
	}
	if size > int(wire.MaxDataPayload) {
		size = int(wire.MaxDataPayload)
	}
	perSession := int64(frames) * int64(size)

	cfg := session.DefaultConfig()
	cfg.InputCapacity = 64 << 10
	cfg.OutputCapacity = 16 << 10
	cfg.MaxLive = conc + 8
	cfg.MaxRecords = conc + 1024
	cfg.MaxConns = conc + 64
	cfg.AggregateBudget = int64(64<<10+2*(16<<10)) * int64(cfg.MaxLive)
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

	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bench:", err)
		return 1
	}

	var failed atomic.Int64
	var sent atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			dial := func(ctx context.Context) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "tcp", addr)
			}
			c, cerr := client.New(client.Config{
				InputCapacity:     64 << 10,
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
			if cerr != nil {
				failed.Add(1)
				return
			}
			seed := uint64(i + 1)
			spec := wire.Spec{
				Argv: []string{exe, "testproc", "sink", "--seed", fmt.Sprint(seed),
					"--expect-length", fmt.Sprint(perSession)},
				Cwd: "/tmp",
			}
			src := &chunkReader{r: &testproc.Reader{Seed: seed, Remaining: uint64(perSession)}, max: size}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			res, rerr := c.Run(ctx, spec, src, nopWriter{}, nopWriter{})
			if rerr != nil {
				failed.Add(1)
				return
			}
			sent.Add(int64(res.Stdin.Written))
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	totalFrames := int64(conc) * int64(frames)
	totalBytes := int64(conc) * perSession
	fmt.Printf("connections: %d, DATA frames per connection: %d, payload: %d bytes\n", conc, frames, size)
	fmt.Printf("wall time: %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("DATA frames/s: %.0f\n", float64(totalFrames)/elapsed.Seconds())
	fmt.Printf("payload throughput: %.1f MiB/s (%.1f MiB/s per connection)\n",
		float64(totalBytes)/elapsed.Seconds()/(1<<20),
		float64(totalBytes)/elapsed.Seconds()/(1<<20)/float64(conc))
	fmt.Printf("stdin bytes written: %d of %d\n", sent.Load(), totalBytes)
	fmt.Printf("failed sessions: %d, goroutines: %d, fds: %d\n",
		failed.Load(), runtimeGoroutines(), fdCount())
	if failed.Load() > 0 || sent.Load() != totalBytes {
		return 1
	}
	return 0
}
