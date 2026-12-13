// Package synthetic provides a process-free workload for protocol benchmarks.
//
// It is a benchmarking seam, not an execution engine. The relay still creates
// real OS pipes, runs its real input/output pumps, replay logs, credit
// accounting, generation fencing and lifecycle transitions; only the child
// process is replaced by an in-process endpoint. Results measured with it must
// never be reported as real subprocess execution.
package synthetic

import (
	"fmt"
	"io"
	"strconv"
	"sync/atomic"

	"relayexec/internal/session"
	"relayexec/internal/wire"
)

// Counters aggregate what the endpoints did, so the harness can assert that
// every session really transferred and verified its bytes.
type Counters struct {
	Launches   atomic.Uint64
	StdinBytes atomic.Uint64
	StdoutB    atomic.Uint64
	Mismatches atomic.Uint64
	Failures   atomic.Uint64
}

// mix is splitmix64's finalizer, used to derive a value from an absolute stream
// position so a verifier can check any offset independently of read boundaries.
func mix(z uint64) uint64 {
	z += 0x9E3779B97F4A7C15
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func wordAt(seed, j uint64) uint64 { return mix(seed ^ (j * 0xD1B54A32D192ED03)) }

// StdoutSeed returns the seed a session uses for its stdout stream, so an
// independent verifier can recompute the expected bytes.
func StdoutSeed(seed uint64) uint64 { return seed ^ 0x5DEECE66D }

// FillAt writes the pattern for [off, off+len(dst)) into dst. It is exported so
// tests can verify delivered bytes independently of the endpoint that produced
// them.
func FillAt(dst []byte, seed, off uint64) { fillAt(dst, seed, off) }

// fillAt writes the pattern for [off, off+len(dst)) into dst.
func fillAt(dst []byte, seed, off uint64) {
	i := 0
	for i < len(dst) {
		abs := off + uint64(i)
		w := wordAt(seed, abs/8)
		pos := uint(abs % 8)
		for pos < 8 && i < len(dst) {
			dst[i] = byte(w >> (8 * pos))
			i++
			pos++
		}
	}
}

// Reader produces the stdin stream a synthetic session transfers.
type Reader struct {
	Seed      uint64
	Remaining uint64
	Off       uint64
}

func (r *Reader) Read(p []byte) (int, error) {
	if r.Remaining == 0 {
		return 0, io.EOF
	}
	n := len(p)
	if uint64(n) > r.Remaining {
		n = int(r.Remaining)
	}
	fillAt(p[:n], r.Seed, r.Off)
	r.Off += uint64(n)
	r.Remaining -= uint64(n)
	return n, nil
}

type endpoint struct {
	in, out uint64
	seed    uint64
	stats   *Counters
}

// Factory returns a session endpoint factory that records its activity.
func Factory(st *Counters) session.EndpointFactory {
	return func(spec wire.Spec) session.Endpoint {
		in, out, seed := parseSpec(spec)
		return &endpoint{in: in, out: out, seed: seed, stats: st}
	}
}

// parseSpec reads the workload from argv, defaulting to zero-length streams so a
// malformed spec cannot make the benchmark look busy.
func parseSpec(spec wire.Spec) (in, out, seed uint64) {
	for i := 1; i+1 < len(spec.Argv); i += 2 {
		v, err := strconv.ParseUint(spec.Argv[i+1], 10, 64)
		if err != nil {
			continue
		}
		switch spec.Argv[i] {
		case "--stdin-length":
			in = v
		case "--stdout-bytes":
			out = v
		case "--seed":
			seed = v
		}
	}
	return in, out, seed
}

const chunk = 32 << 10

func (e *endpoint) Run(stdin io.Reader, stdout, stderr io.Writer) error {
	e.stats.Launches.Add(1)

	buf := make([]byte, chunk)
	want := make([]byte, chunk)
	var off uint64
	for off < e.in {
		n := len(buf)
		if uint64(n) > e.in-off {
			n = int(e.in - off)
		}
		got, err := io.ReadFull(stdin, buf[:n])
		if got > 0 {
			fillAt(want[:got], e.seed, off)
			if !equal(buf[:got], want[:got]) {
				e.stats.Mismatches.Add(1)
				return fmt.Errorf("stdin pattern mismatch at offset %d", off)
			}
			off += uint64(got)
			e.stats.StdinBytes.Add(uint64(got))
		}
		if err != nil {
			e.stats.Failures.Add(1)
			return fmt.Errorf("short stdin at offset %d: %w", off, err)
		}
	}

	// stdout uses a different seed so a crossed wire cannot match by accident.
	for written := uint64(0); written < e.out; {
		n := len(buf)
		if uint64(n) > e.out-written {
			n = int(e.out - written)
		}
		fillAt(buf[:n], e.seed^0x5DEECE66D, written)
		if _, err := stdout.Write(buf[:n]); err != nil {
			e.stats.Failures.Add(1)
			return fmt.Errorf("write stdout at offset %d: %w", written, err)
		}
		written += uint64(n)
		e.stats.StdoutB.Add(uint64(n))
	}
	return nil
}

func equal(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
