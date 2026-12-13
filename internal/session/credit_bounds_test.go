package session

import (
	"math"
	"net"
	"testing"
	"time"

	"relayexec/internal/wire"
)

func waitMS(n int) { time.Sleep(time.Duration(n) * time.Millisecond) }

// newCreditFixture builds an execution whose stdout has 100 produced bytes and a
// live attachment that has already sent all of them.
func newCreditFixture(t *testing.T) (*Execution, *attachment, net.Conn) {
	t.Helper()
	e := newTestExecution(t, 4096)
	payload := make([]byte, 100)
	for i := range payload {
		payload[i] = byte(i)
	}
	if err := e.stdout.log.Append(payload); err != nil {
		t.Fatal(err)
	}
	a, peer := net.Pipe()
	at := newAttachment(e, a, 1)
	e.mu.Lock()
	e.attach = at
	e.generation = 1
	e.mu.Unlock()
	at.sentStdout = 100
	return e, at, peer
}

// TestAckDistinguishesStaleValidAndImpossible covers the three ACK cases that
// must not be conflated: a stale cumulative ACK is harmless, a valid one advances
// retirement, and an ACK beyond produced or sent bytes is a protocol error.
func TestAckDistinguishesStaleValidAndImpossible(t *testing.T) {
	e, at, peer := newCreditFixture(t)
	defer peer.Close()
	defer at.close()

	if err := e.ackOutput(at, wire.StreamStdout, 40); err != nil {
		t.Fatalf("valid cumulative ACK 40 rejected: %v", err)
	}
	if _, end := e.stdout.log.Bounds(); end != 100 {
		t.Fatalf("produced end changed to %d", end)
	}

	// Stale: below the retained base and below the sent cursor. Must be ignored
	// rather than treated as a rewind or an error.
	before, _ := e.stdout.log.Bounds()
	if err := e.ackOutput(at, wire.StreamStdout, 10); err != nil {
		t.Fatalf("stale ACK 10 should be ignored, got error: %v", err)
	}
	after, _ := e.stdout.log.Bounds()
	if after < before {
		t.Fatalf("retirement moved backwards: %d -> %d", before, after)
	}

	// Impossible: ahead of what was produced.
	if err := e.ackOutput(at, wire.StreamStdout, 101); err == nil {
		t.Fatal("ACK beyond produced bytes was accepted")
	}
	// Impossible: ahead of what was sent but within produced.
	at.sentStdout = 50
	if err := e.ackOutput(at, wire.StreamStdout, 60); err == nil {
		t.Fatal("ACK beyond sent bytes was accepted")
	}
}

// TestWindowGrantsClampButRejectImpossibleOffsets pins the credit rule: a smaller
// grant must never reduce credit or stall the stream, while an absurd or
// overflowing grant must be rejected rather than silently authorizing unbounded
// output.
func TestWindowGrantsClampButRejectImpossibleOffsets(t *testing.T) {
	e, at, peer := newCreditFixture(t)
	defer peer.Close()
	defer at.close()

	at.sentStdout = 0
	if err := e.setWindow(at, wire.StreamStdout, 90); err != nil {
		t.Fatalf("valid window 90 rejected: %v", err)
	}
	if at.winStdout != 90 {
		t.Fatalf("window = %d, want 90", at.winStdout)
	}
	// A stale, smaller grant must clamp up, not shrink credit.
	if err := e.setWindow(at, wire.StreamStdout, 30); err != nil {
		t.Fatalf("stale window 30 rejected: %v", err)
	}
	if at.winStdout != 90 {
		t.Fatalf("window regressed to %d after stale grant", at.winStdout)
	}
	// Integer overflow must be caught by the bounds check, not wrap around.
	if err := e.setWindow(at, wire.StreamStdout, math.MaxUint64); err == nil {
		t.Fatal("overflowing window was accepted")
	}
	if at.winStdout != 90 {
		t.Fatalf("rejected grant still changed window to %d", at.winStdout)
	}
	// A stale attachment must not be able to move credit at all.
	e.mu.Lock()
	e.generation = 2
	e.mu.Unlock()
	if err := e.setWindow(at, wire.StreamStdout, 95); err == nil {
		t.Fatal("stale attachment changed the window")
	}
}

// TestWindowNeverBelowSentBytes pins the clamp that makes stale grants harmless:
// a grant below the sent cursor must be raised to it, never shrink credit below
// data the broker has already written.
func TestWindowNeverBelowSentBytes(t *testing.T) {
	e, at, peer := newCreditFixture(t)
	defer peer.Close()
	defer at.close()
	if err := e.setWindow(at, wire.StreamStdout, 10); err != nil {
		t.Fatal(err)
	}
	if at.winStdout != 100 {
		t.Fatalf("window = %d, want clamp to sent 100", at.winStdout)
	}
}

// TestDrainDeadlineIsProgressBased checks that a session which keeps
// acknowledging output is not failed by a fixed interval, while a silent one
// still is. This is the defect that failed 678 of 10,000 synthetic sessions under
// admission queueing.
func TestDrainDeadlineIsProgressBased(t *testing.T) {
	e := newTestExecution(t, 4096)
	e.cfg.DrainDeadline = 40 * 1e6 // 40ms
	a, peer := net.Pipe()
	defer peer.Close()
	at := newAttachment(e, a, 1)
	defer at.close()
	e.mu.Lock()
	e.attach = at
	e.generation = 1
	e.state = StateRunning
	e.mu.Unlock()

	if err := e.stdout.log.Append(make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	at.sentStdout = 100
	e.armDrainLocked()

	// Three acknowledgements spaced across more than one deadline: each is
	// progress, so the execution must still be alive at the end.
	for i := 1; i <= 3; i++ {
		waitMS(25)
		if err := e.ackOutput(at, wire.StreamStdout, uint64(i*10)); err != nil {
			t.Fatalf("ack %d: %v", i*10, err)
		}
		e.refreshDrain()
	}
	e.mu.Lock()
	terminal := e.state.Terminal()
	e.mu.Unlock()
	if terminal {
		t.Fatal("progressing session was failed by the drain deadline")
	}

	// With no further progress the deadline must still fire, so a stalled
	// consumer cannot hold resources forever.
	waitMS(120)
	e.mu.Lock()
	eof := e.stdout.eof
	e.mu.Unlock()
	if !eof {
		t.Fatal("stalled consumer was never cut off by the drain deadline")
	}
}
