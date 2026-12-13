package session_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/session"
	"relayexec/internal/synthetic"
	"relayexec/internal/wire"
)

// cutConn fails the connection once, after n bytes have been written, which
// produces a transport failure mid-stream rather than between round trips.
type cutConn struct {
	net.Conn
	remaining *atomic.Int64
	cut       *atomic.Bool
}

var errCut = &net.OpError{Op: "write", Net: "test", Err: net.ErrClosed}

func (c *cutConn) Write(p []byte) (int, error) {
	rem := c.remaining.Load()
	if rem < 0 {
		return c.Conn.Write(p)
	}
	if c.cut.Load() {
		return 0, errCut
	}
	if int64(len(p)) >= rem {
		n := int(rem)
		if n > 0 {
			_, _ = c.Conn.Write(p[:n])
		}
		c.remaining.Store(0)
		c.cut.Store(true)
		_ = c.Conn.Close()
		return n, errCut
	}
	n, err := c.Conn.Write(p)
	c.remaining.Add(-int64(n))
	return n, err
}

// verifySink checks delivered stdout bytes against the pattern computed
// independently, so a corrupted or reordered stream cannot pass.
type verifySink struct {
	seed     uint64
	off      uint64
	mismatch atomic.Uint64
	want     []byte
}

func (s *verifySink) Write(p []byte) (int, error) {
	if cap(s.want) < len(p) {
		s.want = make([]byte, len(p))
	}
	w := s.want[:len(p)]
	synthetic.FillAt(w, synthetic.StdoutSeed(s.seed), s.off)
	for i := range p {
		if p[i] != w[i] {
			s.mismatch.Add(1)
			break
		}
	}
	s.off += uint64(len(p))
	return len(p), nil
}

// TestReferenceModelUnderDeterministicCuts is the independent reference state
// machine: it asserts the protocol invariants that must hold for every supported
// recovery, against a real broker, real pipes and real replay, with the payload
// generated and verified byte-by-byte from an independent model of the stream.
//
// Invariants:
//   - written <= accepted <= produced (no byte is credited before it is accepted)
//   - delivered == produced (every byte arrives, in order, exactly once)
//   - one endpoint launch per execution (a reconnect never restarts the child)
//   - a cut that fires implies at least two connections
func TestReferenceModelUnderDeterministicCuts(t *testing.T) {
	cuts := []int64{0, 4096, 100000, 300000}
	for _, cut := range cuts {
		for _, seed := range []uint64{7, 4242} {
			cut, seed := cut, seed
			name := "no-cut"
			if cut > 0 {
				name = "cut"
			}
			t.Run(name, func(t *testing.T) {
				var st synthetic.Counters
				cfg := session.DefaultConfig()
				cfg.InputCapacity = 64 << 10
				cfg.OutputCapacity = 64 << 10
				cfg.MaxLive = 16
				cfg.MaxRecords = 64
				cfg.MaxConns = 64
				cfg.Endpoint = synthetic.Factory(&st)
				cfg.DrainDeadline = 2 * time.Second
				b, err := session.NewBroker(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer b.Close()
				ln, addr, err := session.ListenTCP("")
				if err != nil {
					t.Fatal(err)
				}
				go func() { _ = b.Serve(ln) }()

				const total = 524288
				var remaining atomic.Int64
				var cutFired atomic.Bool
				var dialed atomic.Int32
				remaining.Store(int64(cut))
				// Only the first connection is cut once; reconnects must be able to
				// make progress, exactly like a real network recovering.
				dial := func(ctx context.Context) (net.Conn, error) {
					var d net.Dialer
					c, derr := d.DialContext(ctx, "tcp", addr)
					if derr != nil {
						return nil, derr
					}
					if cut <= 0 {
						return c, nil
					}
					if dialed.Add(1) > 1 {
						remaining.Store(-1)
					}
					return &cutConn{Conn: c, remaining: &remaining, cut: &cutFired}, nil
				}
				cl, err := client.New(client.Config{
					InputCapacity:     64 << 10,
					OutputCapacity:    64 << 10,
					HandshakeTimeout:  10 * time.Second,
					WriteTimeout:      10 * time.Second,
					KeepAliveInterval: time.Second,
					IdleTimeout:       30 * time.Second,
					ReconnectDeadline: 30 * time.Second,
					CancelWait:        time.Second,
					MinBackoff:        time.Millisecond,
					MaxBackoff:        10 * time.Millisecond,
				}, dial)
				if err != nil {
					t.Fatal(err)
				}
				sink := &verifySink{seed: seed}
				spec := wire.Spec{
					Argv: []string{"synthetic", "--stdin-length", "524288",
						"--stdout-bytes", "524288", "--seed", itoa(seed)},
					Cwd: "/tmp",
				}
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				res, rerr := cl.Run(ctx, spec,
					&synthetic.Reader{Seed: seed, Remaining: total}, sink, discard{})
				if rerr != nil {
					t.Fatalf("run failed: %v", rerr)
				}

				if res.Stdin.Written > res.Stdin.Accepted {
					t.Fatalf("written %d > accepted %d", res.Stdin.Written, res.Stdin.Accepted)
				}
				if res.Stdin.Accepted > res.InputProduced {
					t.Fatalf("accepted %d > produced %d", res.Stdin.Accepted, res.InputProduced)
				}
				if res.InputProduced != uint64(total) {
					t.Fatalf("produced %d, want %d", res.InputProduced, total)
				}
				if res.DeliveredStdout != uint64(total) {
					t.Fatalf("delivered %d, want %d", res.DeliveredStdout, total)
				}
				if got := sink.mismatch.Load(); got != 0 {
					t.Fatalf("%d stdout byte mismatches at offset %d", got, sink.off)
				}
				if got := st.Launches.Load(); got != 1 {
					t.Fatalf("endpoint launched %d times, want exactly 1", got)
				}
				if got := st.StdinBytes.Load(); got != uint64(total) {
					t.Fatalf("endpoint verified %d stdin bytes, want %d", got, total)
				}
				if cut > 0 {
					if !cutFired.Load() {
						t.Fatal("scheduled transport cut never fired")
					}
					if res.Connections < 2 {
						t.Fatalf("cut fired but only %d connection(s)", res.Connections)
					}
				}
			})
		}
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

func itoa(u uint64) string {
	if u == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for u > 0 {
		i--
		b[i] = byte('0' + u%10)
		u /= 10
	}
	return string(b[i:])
}

var _ = sync.Mutex{}
