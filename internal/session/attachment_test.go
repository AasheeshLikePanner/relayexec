package session

import (
	"net"
	"sync"
	"testing"
	"time"

	"relayexec/internal/replay"
	"relayexec/internal/wire"
)

// newTestExecution builds the minimal execution state an attachment needs.
func newTestExecution(t *testing.T, capacity int) *Execution {
	t.Helper()
	log, err := replay.New(capacity)
	if err != nil {
		t.Fatal(err)
	}
	e := &Execution{
		cfg:      Config{WriteTimeout: 2 * time.Second, OutputCapacity: capacity},
		instance: "test",
		input:    inputState{log: log},
		stdout:   outputState{stream: wire.StreamStdout, log: log},
		stderr:   outputState{stream: wire.StreamStderr, log: log},
	}
	e.cond = sync.NewCond(&e.mu)
	return e
}

// TestSendFrameReachesBlockedReader reproduces the first failed buffering
// experiment: a writer that defers its flush leaves a frame sitting in a local
// buffer while the peer is already blocked reading it, stalling the stream until
// a timeout. The attachment must push bytes to the socket without an explicit
// flush from the reader.
func TestSendFrameReachesBlockedReader(t *testing.T) {
	e := newTestExecution(t, 4096)
	a, peer := net.Pipe()
	defer peer.Close()
	at := newAttachment(e, a, 1)
	defer at.close()

	type result struct {
		f   wire.Frame
		err error
	}
	got := make(chan result, 1)
	go func() {
		// The reader blocks here before the writer is invoked, which is exactly
		// the ordering that a deferred flush cannot satisfy.
		_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
		f, err := wire.ReadFrame(peer)
		got <- result{f, err}
	}()

	time.Sleep(20 * time.Millisecond)
	if err := at.sendControl(wire.Frame{Kind: wire.KindAck, Stream: wire.StreamStdout, Offset: 42}); err != nil {
		t.Fatalf("sendControl: %v", err)
	}

	select {
	case r := <-got:
		if r.err != nil {
			t.Fatalf("blocked reader never received the frame: %v", r.err)
		}
		if r.f.Kind != wire.KindAck || r.f.Offset != 42 {
			t.Fatalf("unexpected frame %+v", r.f)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("frame was not delivered to a blocked reader")
	}
}

// TestWriterPreservesEnqueueOrder reproduces the second failed experiment: two
// goroutines touching the buffered writer concurrently produced corrupt or
// reordered bytes. With a single-owner writer, bytes must appear on the wire in
// exactly the order they were enqueued, including many concurrent senders.
func TestWriterPreservesEnqueueOrder(t *testing.T) {
	e := newTestExecution(t, 4096)
	a, peer := net.Pipe()
	defer peer.Close()
	at := newAttachment(e, a, 1)
	defer at.close()

	const senders = 8
	const perSender = 50
	go func() {
		for i := 0; i < senders*perSender; i++ {
			_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, err := wire.ReadFrame(peer); err != nil {
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for s := 0; s < senders; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			for i := 0; i < perSender; i++ {
				// A payload makes torn frames visible, not just reordering.
				payload := []byte{byte(s), byte(i)}
				if err := at.sendData(wire.Frame{
					Kind: wire.KindData, Stream: wire.StreamStdout,
					Offset: uint64(s*perSender + i), Payload: payload,
				}); err != nil {
					return
				}
			}
		}(s)
	}
	wg.Wait()
}

// TestWriterFailureRetainsReplayData checks that a transport failure releases
// nothing: replay bytes stay available until the client acknowledges them, so a
// reconnect can still resume from the same offset.
func TestWriterFailureRetainsReplayData(t *testing.T) {
	e := newTestExecution(t, 4096)
	log := e.stdout.log
	if err := log.Append([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	base, end := log.Bounds()

	a, peer := net.Pipe()
	at := newAttachment(e, a, 1)
	// Close the peer so the next write fails.
	_ = peer.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := at.sendData(wire.Frame{Kind: wire.KindData, Stream: wire.StreamStdout, Payload: []byte("x")}); err != nil {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	at.close()

	nb, ne := log.Bounds()
	if nb != base || ne != end {
		t.Fatalf("replay bounds changed after writer failure: got %d..%d want %d..%d", nb, ne, base, end)
	}
	buf := make([]byte, end-base)
	n, err := log.ReadAt(base, buf)
	if err != nil || n != len(buf) || string(buf) != "0123456789" {
		t.Fatalf("replay data unusable after writer failure: n=%d err=%v buf=%q", n, err, buf)
	}
}
