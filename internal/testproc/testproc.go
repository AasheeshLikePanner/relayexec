// Package testproc implements the deterministic child processes used by
// RelayExec's correctness tests and fault demo.
//
// A stream is defined by a 64-bit seed and a byte offset, so a producer, a
// child verifier and an independent sink verifier can all derive the same
// bytes without materialising them.
package testproc

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"hash"
	"io"
	"os"
)

// blockIndex returns the splitmix64 output for one 8-byte block of a stream.
func blockIndex(seed, index uint64) uint64 {
	x := seed + index*0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

// Fill writes the deterministic stream for seed starting at absolute offset.
func Fill(seed, offset uint64, p []byte) {
	i := 0
	for i < len(p) {
		pos := offset + uint64(i)
		b := blockIndex(seed, pos>>3) >> ((pos & 7) * 8)
		shift := (pos & 7) * 8
		for shift < 64 && i < len(p) {
			p[i] = byte(b)
			b >>= 8
			shift += 8
			i++
		}
	}
}

// Sum returns the SHA-256 and length of the first length bytes of a stream.
func Sum(seed, length uint64) (string, uint64) {
	h := sha256.New()
	buf := make([]byte, 64<<10)
	var off uint64
	for off < length {
		n := uint64(len(buf))
		if n > length-off {
			n = length - off
		}
		Fill(seed, off, buf[:n])
		h.Write(buf[:n])
		off += n
	}
	return hex.EncodeToString(h.Sum(nil)), length
}

// Reader produces a deterministic stream incrementally.
type Reader struct {
	Seed      uint64
	Offset    uint64
	Remaining uint64
}

func (r *Reader) Read(p []byte) (int, error) {
	if r.Remaining == 0 {
		return 0, io.EOF
	}
	n := uint64(len(p))
	if n > r.Remaining {
		n = r.Remaining
	}
	Fill(r.Seed, r.Offset, p[:n])
	r.Offset += n
	r.Remaining -= n
	return int(n), nil
}

// HashingReader verifies that the wrapped deterministic stream is produced
// exactly once and reports its hash.
type HashingReader struct {
	R    *Reader
	Sum  hash.Hash
	read uint64
}

func NewHashingReader(seed, length uint64) *HashingReader {
	return &HashingReader{R: &Reader{Seed: seed, Remaining: length}, Sum: sha256.New()}
}

func (h *HashingReader) Read(p []byte) (int, error) {
	n, err := h.R.Read(p)
	if n > 0 {
		h.Sum.Write(p[:n])
		h.read += uint64(n)
	}
	return n, err
}

func (h *HashingReader) ReadBytes() uint64 { return h.read }
func (h *HashingReader) SHA256() string    { return hex.EncodeToString(h.Sum.Sum(nil)) }

// Report is one line of the child's append-only side-effect marker.
type Report struct {
	Event  string `json:"event"`
	PID    int    `json:"pid"`
	Mode   string `json:"mode"`
	Length uint64 `json:"length"`
	SHA256 string `json:"sha256"`
	Match  bool   `json:"match"`
	Stdin  uint64 `json:"stdin"`
	Stdout uint64 `json:"stdout"`
	Stderr uint64 `json:"stderr"`
	Error  string `json:"error,omitempty"`
}

// Main dispatches the hidden helper modes. It returns a process exit code.
func Main(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "testproc: mode required (sink|mixed)")
		return 2
	}
	switch args[0] {
	case "sink":
		return runSink(args[1:])
	case "mixed":
		return runMixed(args[1:])
	case "emit":
		return runEmit(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "testproc: unknown mode %q (sink|mixed|emit)\n", args[0])
		return 2
	}
}

func runEmit(args []string) int {
	fs := flag.NewFlagSet("testproc emit", flag.ContinueOnError)
	seed := fs.Uint64("seed", 42, "deterministic stream seed")
	n := fs.Uint64("bytes", 1024, "bytes to emit")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := emit(*seed, *n, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "testproc emit:", err)
		return 1
	}
	return 0
}

func openReport(path string) (*os.File, error) {
	if path == "" {
		return nil, nil
	}
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
}

func writeReport(f *os.File, r Report) {
	if f == nil {
		return
	}
	b, err := json.Marshal(r)
	if err != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
}

// verify reads r to EOF and checks every byte against the deterministic stream.
func verify(seed uint64, r io.Reader, expected uint64) (uint64, string, bool, error) {
	h := sha256.New()
	buf := make([]byte, 64<<10)
	want := make([]byte, 64<<10)
	var off uint64
	for {
		n, err := r.Read(buf)
		if n > 0 {
			Fill(seed, off, want[:n])
			if !bytes.Equal(buf[:n], want[:n]) {
				show := n
				if show > 8 {
					show = 8
				}
				return off, hex.EncodeToString(h.Sum(nil)), false,
					fmt.Errorf("input mismatch at offset %d: got %x want %x", off, buf[:show], want[:show])
			}
			h.Write(buf[:n])
			off += uint64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return off, hex.EncodeToString(h.Sum(nil)), false, err
		}
	}
	ok := expected == 0 || off == expected
	return off, hex.EncodeToString(h.Sum(nil)), ok, nil
}

func runSink(args []string) int {
	fs := flag.NewFlagSet("testproc sink", flag.ContinueOnError)
	seed := fs.Uint64("seed", 42, "deterministic stream seed")
	expect := fs.Uint64("expect-length", 0, "expected input length; 0 accepts any")
	reportPath := fs.String("report", "", "append report lines to this file")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rep, err := openReport(*reportPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "testproc:", err)
		return 2
	}
	if rep != nil {
		defer rep.Close()
	}
	writeReport(rep, Report{Event: "start", PID: os.Getpid(), Mode: "sink"})

	length, sum, ok, verr := verify(*seed, os.Stdin, *expect)
	out := Report{Event: "done", PID: os.Getpid(), Mode: "sink", Length: length, SHA256: sum, Match: ok}
	if verr != nil {
		out.Error = verr.Error()
		fmt.Fprintln(os.Stderr, "testproc sink:", verr)
	}
	writeReport(rep, out)
	if b, err := json.Marshal(out); err == nil {
		fmt.Println(string(b))
	}
	if verr != nil || !ok {
		return 1
	}
	return 0
}

func runMixed(args []string) int {
	fs := flag.NewFlagSet("testproc mixed", flag.ContinueOnError)
	seed := fs.Uint64("seed", 42, "deterministic stream seed")
	stdinLen := fs.Uint64("stdin-length", 0, "expected stdin length; 0 accepts any")
	stdoutBytes := fs.Uint64("stdout-bytes", 0, "bytes to emit on stdout")
	stderrBytes := fs.Uint64("stderr-bytes", 0, "bytes to emit on stderr")
	reportPath := fs.String("report", "", "append report lines to this file")
	code := fs.Int("exit", 0, "exit code after the streams complete")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rep, err := openReport(*reportPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "testproc:", err)
		return 2
	}
	if rep != nil {
		defer rep.Close()
	}
	writeReport(rep, Report{Event: "start", PID: os.Getpid(), Mode: "mixed"})

	type stdinResult struct {
		length uint64
		sum    string
		ok     bool
		err    error
	}
	stdinCh := make(chan stdinResult, 1)
	go func() {
		length, sum, ok, err := verify(*seed, os.Stdin, *stdinLen)
		stdinCh <- stdinResult{length, sum, ok, err}
	}()
	outCh := make(chan error, 2)
	go func() { outCh <- emit(*seed^StdoutSeed, *stdoutBytes, os.Stdout) }()
	go func() { outCh <- emit(*seed^StderrSeed, *stderrBytes, os.Stderr) }()

	in := <-stdinCh
	outErr, errErr := <-outCh, <-outCh

	out := Report{
		Event:  "done",
		PID:    os.Getpid(),
		Mode:   "mixed",
		Length: in.length,
		SHA256: in.sum,
		Match:  in.ok,
		Stdin:  in.length,
		Stdout: *stdoutBytes,
		Stderr: *stderrBytes,
	}
	switch {
	case in.err != nil:
		out.Error = in.err.Error()
	case outErr != nil:
		out.Error = "stdout: " + outErr.Error()
	case errErr != nil:
		out.Error = "stderr: " + errErr.Error()
	}
	writeReport(rep, out)
	if out.Error != "" {
		fmt.Fprintln(os.Stderr, "testproc mixed:", out.Error)
	}
	if out.Error != "" || !in.ok {
		return 1
	}
	if *code < 0 || *code > 255 {
		return 255
	}
	return *code
}

// emit writes n bytes of the deterministic stream to w.
func emit(seed, n uint64, w io.Writer) error {
	buf := make([]byte, 32<<10)
	var off uint64
	for off < n {
		chunk := uint64(len(buf))
		if chunk > n-off {
			chunk = n - off
		}
		Fill(seed, off, buf[:chunk])
		if _, err := w.Write(buf[:chunk]); err != nil {
			return err
		}
		off += chunk
	}
	return nil
}

const (
	// StdoutSeed and StderrSeed derive a child's output streams from its input
	// seed so both sides verify independently.
	StdoutSeed = 0x11
	StderrSeed = 0x22
)
