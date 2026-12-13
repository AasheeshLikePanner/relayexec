// Package wire implements RelayExec protocol v1 framing and validation.
//
// A frame is a fixed 16-byte header followed by a bounded payload:
//
//	version u8 | kind u8 | stream u8 | flags u8 | payload length u32 BE | offset u64 BE
//
// The codec allocates only after validating kind, stream, direction-independent
// size limits and offset arithmetic. A partial frame is never returned to the
// caller, so a disconnect mid-header or mid-payload has no application effect.
package wire

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strings"
	"sync"
)

const (
	Version           = 1
	HeaderSize        = 16
	MaxDataPayload    = 32 << 10
	MaxControlPayload = 16 << 10
	MaxArgv           = 256
	MaxArgLength      = 16 << 10
	MaxSpecBytes      = 64 << 10
	MaxCwdLength      = 4096
)

// Stream IDs.
const (
	StreamControl uint8 = 0
	StreamStdin   uint8 = 1
	StreamStdout  uint8 = 2
	StreamStderr  uint8 = 3
)

// Kind identifies a protocol frame.
type Kind uint8

const (
	KindHello     Kind = 1
	KindHelloAck  Kind = 2
	KindStart     Kind = 3
	KindResume    Kind = 4
	KindReady     Kind = 5
	KindData      Kind = 6
	KindAck       Kind = 7
	KindWindow    Kind = 8
	KindFin       Kind = 9
	KindFinAck    Kind = 10
	KindExit      Kind = 11
	KindCancel    Kind = 12
	KindCancelAck Kind = 13
	KindError     Kind = 14
)

func (k Kind) String() string {
	switch k {
	case KindHello:
		return "HELLO"
	case KindHelloAck:
		return "HELLO_ACK"
	case KindStart:
		return "START"
	case KindResume:
		return "RESUME"
	case KindReady:
		return "READY"
	case KindData:
		return "DATA"
	case KindAck:
		return "ACK"
	case KindWindow:
		return "WINDOW"
	case KindFin:
		return "FIN"
	case KindFinAck:
		return "FIN_ACK"
	case KindExit:
		return "EXIT"
	case KindCancel:
		return "CANCEL"
	case KindCancelAck:
		return "CANCEL_ACK"
	case KindError:
		return "ERROR"
	default:
		return fmt.Sprintf("KIND(%d)", uint8(k))
	}
}

// Frame is one protocol frame. Payload ownership passes to the caller of
// ReadFrame. WriteFrame does not retain it.
type Frame struct {
	Kind    Kind
	Stream  uint8
	Offset  uint64
	Payload []byte
}

// Code is a stable, machine-readable protocol error code.
type Code string

const (
	CodeBadVersion        Code = "bad_version"
	CodeBadKind           Code = "bad_kind"
	CodeBadStream         Code = "bad_stream"
	CodeBadFlags          Code = "bad_flags"
	CodeTooLarge          Code = "too_large"
	CodeBadOffset         Code = "bad_offset"
	CodeMalformed         Code = "malformed"
	CodeUnauthorized      Code = "unauthorized"
	CodeSpecConflict      Code = "spec_conflict"
	CodeInstanceMismatch  Code = "instance_mismatch"
	CodeUnknownExecution  Code = "unknown_execution"
	CodeRetentionGap      Code = "retention_gap"
	CodeGap               Code = "gap"
	CodeFinConflict       Code = "fin_conflict"
	CodeStaleAttachment   Code = "stale_attachment"
	CodeClosed            Code = "closed"
	CodeResource          Code = "resource_exhausted"
	CodeBadState          Code = "bad_state"
	CodeUnknownOutcome    Code = "unknown_outcome"
	CodeInternal          Code = "internal"
	CodeCancelUnconfirmed Code = "cancel_unconfirmed"
	CodeCancelled         Code = "cancelled"
	CodeTimeout           Code = "timeout"
)

// ProtocolError is a typed protocol failure. Message is safe to show to a
// local user; it never contains a secret.
type ProtocolError struct {
	Code      Code
	Message   string
	Retryable bool
}

func (e *ProtocolError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func ProtoErr(code Code, msg string, retryable bool) *ProtocolError {
	return &ProtocolError{Code: code, Message: msg, Retryable: retryable}
}

// IncompleteFrame is returned when a disconnect truncates a header or payload.
// The frame must be discarded; the connection is unusable for further frames.
var ErrIncompleteFrame = errors.New("incomplete frame")

// Validate checks all direction-independent frame invariants.
func (f Frame) Validate() error {
	if f.Kind < KindHello || f.Kind > KindError {
		return ProtoErr(CodeBadKind, fmt.Sprintf("unknown frame kind %d", uint8(f.Kind)), false)
	}
	switch f.Kind {
	case KindHello, KindHelloAck, KindStart, KindResume, KindReady,
		KindExit, KindCancel, KindCancelAck, KindError:
		if f.Stream != StreamControl {
			return ProtoErr(CodeBadStream, fmt.Sprintf("%s requires control stream", f.Kind), false)
		}
	case KindFin, KindFinAck:
		if f.Stream != StreamStdin {
			return ProtoErr(CodeBadStream, fmt.Sprintf("%s requires stdin stream", f.Kind), false)
		}
	case KindData, KindAck, KindWindow:
		if f.Stream != StreamStdin && f.Stream != StreamStdout && f.Stream != StreamStderr {
			return ProtoErr(CodeBadStream, fmt.Sprintf("%s requires stream 1, 2 or 3", f.Kind), false)
		}
	}

	if f.Kind == KindData {
		if len(f.Payload) == 0 {
			return ProtoErr(CodeMalformed, "DATA payload cannot be empty", false)
		}
		if len(f.Payload) > MaxDataPayload {
			return ProtoErr(CodeTooLarge, fmt.Sprintf("DATA payload %d exceeds %d", len(f.Payload), MaxDataPayload), false)
		}
		if f.Offset > math.MaxUint64-uint64(len(f.Payload)) {
			return ProtoErr(CodeBadOffset, "DATA offset overflows u64", false)
		}
	} else {
		if len(f.Payload) > MaxControlPayload {
			return ProtoErr(CodeTooLarge, fmt.Sprintf("control payload %d exceeds %d", len(f.Payload), MaxControlPayload), false)
		}
	}

	switch f.Kind {
	case KindAck, KindWindow, KindFin:
		if len(f.Payload) != 0 {
			return ProtoErr(CodeMalformed, fmt.Sprintf("%s must have an empty payload", f.Kind), false)
		}
	case KindHello, KindHelloAck, KindStart, KindResume, KindReady,
		KindFinAck, KindExit, KindCancel, KindCancelAck, KindError:
		if f.Offset != 0 {
			return ProtoErr(CodeBadOffset, fmt.Sprintf("%s must use offset 0", f.Kind), false)
		}
	}
	return nil
}

// ReadFrame reads exactly one frame. It returns ErrIncompleteFrame wrapped with
// the underlying error if the stream ends or fails partway through. No partial
// frame effects are exposed.
func ReadFrame(r io.Reader) (Frame, error) {
	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, fmt.Errorf("%w: header: %v", ErrIncompleteFrame, err)
	}
	if hdr[0] != Version {
		return Frame{}, ProtoErr(CodeBadVersion, fmt.Sprintf("unsupported version %d", hdr[0]), false)
	}
	if hdr[3] != 0 {
		return Frame{}, ProtoErr(CodeBadFlags, fmt.Sprintf("flags must be zero, got %d", hdr[3]), false)
	}
	kind := Kind(hdr[1])
	stream := hdr[2]
	length := binary.BigEndian.Uint32(hdr[4:8])
	offset := binary.BigEndian.Uint64(hdr[8:16])

	if kind == KindData {
		if length == 0 || length > MaxDataPayload {
			return Frame{}, ProtoErr(CodeTooLarge, fmt.Sprintf("invalid DATA length %d", length), false)
		}
	} else if length > MaxControlPayload {
		return Frame{}, ProtoErr(CodeTooLarge, fmt.Sprintf("invalid control length %d", length), false)
	}
	if kind < KindHello || kind > KindError {
		return Frame{}, ProtoErr(CodeBadKind, fmt.Sprintf("unknown frame kind %d", kind), false)
	}
	// Validate stream and offset arithmetic before allocating.
	probe := Frame{Kind: kind, Stream: stream, Offset: offset}
	if err := validateHeaderOnly(probe, length); err != nil {
		return Frame{}, err
	}

	var payload []byte
	if length > 0 {
		payload = make([]byte, int(length))
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, fmt.Errorf("%w: payload: %v", ErrIncompleteFrame, err)
		}
	}
	f := Frame{Kind: kind, Stream: stream, Offset: offset, Payload: payload}
	if err := f.Validate(); err != nil {
		return Frame{}, err
	}
	countDecoded(f)
	return f, nil
}

func validateHeaderOnly(f Frame, length uint32) error {
	if f.Kind < KindHello || f.Kind > KindError {
		return ProtoErr(CodeBadKind, fmt.Sprintf("unknown frame kind %d", uint8(f.Kind)), false)
	}
	switch f.Kind {
	case KindHello, KindHelloAck, KindStart, KindResume, KindReady,
		KindExit, KindCancel, KindCancelAck, KindError:
		if f.Stream != StreamControl {
			return ProtoErr(CodeBadStream, fmt.Sprintf("%s requires control stream", f.Kind), false)
		}
	case KindFin, KindFinAck:
		if f.Stream != StreamStdin {
			return ProtoErr(CodeBadStream, fmt.Sprintf("%s requires stdin stream", f.Kind), false)
		}
	case KindData, KindAck, KindWindow:
		if f.Stream != StreamStdin && f.Stream != StreamStdout && f.Stream != StreamStderr {
			return ProtoErr(CodeBadStream, fmt.Sprintf("%s requires stream 1, 2 or 3", f.Kind), false)
		}
	}
	if f.Kind == KindData {
		if length == 0 {
			return ProtoErr(CodeMalformed, "DATA payload cannot be empty", false)
		}
		if f.Offset > math.MaxUint64-uint64(length) {
			return ProtoErr(CodeBadOffset, "DATA offset overflows u64", false)
		}
	} else if length > MaxControlPayload {
		return ProtoErr(CodeTooLarge, fmt.Sprintf("control payload %d exceeds %d", length, MaxControlPayload), false)
	}
	switch f.Kind {
	case KindAck, KindWindow, KindFin:
		if length != 0 {
			return ProtoErr(CodeMalformed, fmt.Sprintf("%s must have an empty payload", f.Kind), false)
		}
	case KindHello, KindHelloAck, KindStart, KindResume, KindReady,
		KindFinAck, KindExit, KindCancel, KindCancelAck, KindError:
		if f.Offset != 0 {
			return ProtoErr(CodeBadOffset, fmt.Sprintf("%s must use offset 0", f.Kind), false)
		}
	}
	return nil
}

// PutHeader writes a frame header into dst[:HeaderSize]. The caller has already
// placed the payload in the region that follows, so no payload is copied here.
// It is the allocation-free form of EncodeFrame for hot paths.
func PutHeader(dst []byte, kind Kind, stream uint8, offset uint64, payloadLen int) error {
	if len(dst) < HeaderSize {
		return fmt.Errorf("wire: header buffer too small: %d", len(dst))
	}
	if err := validateHeaderOnly(Frame{Kind: kind, Stream: stream, Offset: offset}, uint32(payloadLen)); err != nil {
		return err
	}
	dst[0] = Version
	dst[1] = uint8(kind)
	dst[2] = stream
	dst[3] = 0
	binary.BigEndian.PutUint32(dst[4:8], uint32(payloadLen))
	binary.BigEndian.PutUint64(dst[8:16], offset)
	return nil
}

// EncodeFrame appends the encoded form of f to dst. It validates exactly as
// WriteFrame does, but performs no writes, so callers can batch many frames into
// one syscall.
func EncodeFrame(dst []byte, f Frame) ([]byte, error) {
	if err := f.Validate(); err != nil {
		return dst, err
	}
	var hdr [HeaderSize]byte
	hdr[0] = Version
	hdr[1] = uint8(f.Kind)
	hdr[2] = f.Stream
	hdr[3] = 0
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(f.Payload)))
	binary.BigEndian.PutUint64(hdr[8:16], f.Offset)
	dst = append(dst, hdr[:]...)
	countEncoded(HeaderSize + len(f.Payload))
	return append(dst, f.Payload...), nil
}

// WriteFrame writes one frame, handling partial writes explicitly for any
// io.Writer. Callers on a socket that want one syscall per batch should use
// EncodeFrame and a gather write instead.
func WriteFrame(w io.Writer, f Frame) error {
	if err := f.Validate(); err != nil {
		return err
	}
	var hdr [HeaderSize]byte
	hdr[0] = Version
	hdr[1] = uint8(f.Kind)
	hdr[2] = f.Stream
	hdr[3] = 0
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(f.Payload)))
	binary.BigEndian.PutUint64(hdr[8:16], f.Offset)
	if err := writeFull(w, hdr[:]); err != nil {
		return err
	}
	if len(f.Payload) > 0 {
		if err := writeFull(w, f.Payload); err != nil {
			return err
		}
	}
	countEncoded(HeaderSize + len(f.Payload))
	return nil
}

func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return fmt.Errorf("invalid write count %d", n)
		}
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// Writer serializes complete frames. One Writer must be used per connection,
// from one goroutine at a time; concurrent writes cannot interleave headers.
type Writer struct {
	mu sync.Mutex
	w  io.Writer
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

func (w *Writer) WriteFrame(f Frame) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WriteFrame(w.w, f)
}

// DecodeJSON decodes one strict JSON object: unknown fields, trailing values,
// empty input and literal null are rejected. The payload is already bounded by
// the frame codec.
func DecodeJSON(payload []byte, v any) error {
	if len(payload) == 0 {
		return ProtoErr(CodeMalformed, "empty JSON payload", false)
	}
	if strings.TrimSpace(string(payload)) == "null" {
		return ProtoErr(CodeMalformed, "JSON payload cannot be null", false)
	}
	dec := json.NewDecoder(strings.NewReader(string(payload)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return ProtoErr(CodeMalformed, "invalid JSON: "+err.Error(), false)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return ProtoErr(CodeMalformed, "trailing data after JSON value", false)
	}
	return nil
}

func EncodeJSON(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxControlPayload {
		return nil, ProtoErr(CodeTooLarge, "JSON control payload too large", false)
	}
	return b, nil
}

// NewID returns a random 128-bit identifier as 32 lowercase hex characters.
func NewID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func ValidID(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func ConstantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// Spec is the immutable command description bound to an execution ID.
type Spec struct {
	Argv []string `json:"argv"`
	Cwd  string   `json:"cwd"`
}

func (s Spec) Validate() error {
	if len(s.Argv) == 0 || len(s.Argv) > MaxArgv {
		return ProtoErr(CodeMalformed, fmt.Sprintf("argv must contain 1..%d entries", MaxArgv), false)
	}
	if s.Cwd == "" || !filepath.IsAbs(s.Cwd) {
		return ProtoErr(CodeMalformed, "cwd must be an absolute path", false)
	}
	if len(s.Cwd) > MaxCwdLength || strings.IndexByte(s.Cwd, 0) >= 0 {
		return ProtoErr(CodeMalformed, "invalid cwd", false)
	}
	total := len(s.Cwd)
	for i, a := range s.Argv {
		if len(a) > MaxArgLength {
			return ProtoErr(CodeMalformed, fmt.Sprintf("argv[%d] too long", i), false)
		}
		if strings.IndexByte(a, 0) >= 0 {
			return ProtoErr(CodeMalformed, fmt.Sprintf("argv[%d] contains NUL", i), false)
		}
		total += len(a)
	}
	if total > MaxSpecBytes {
		return ProtoErr(CodeMalformed, "command specification too large", false)
	}
	return nil
}

func (s Spec) Digest() string {
	h := sha256.New()
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(s.Cwd)))
	h.Write(n[:])
	h.Write([]byte(s.Cwd))
	for _, a := range s.Argv {
		binary.BigEndian.PutUint64(n[:], uint64(len(a)))
		h.Write(n[:])
		h.Write([]byte(a))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s Spec) Equal(o Spec) bool {
	if s.Cwd != o.Cwd || len(s.Argv) != len(o.Argv) {
		return false
	}
	for i := range s.Argv {
		if s.Argv[i] != o.Argv[i] {
			return false
		}
	}
	return true
}

// Control payloads. They are strict JSON and never contain the resume secret in
// diagnostics or logs.

type Hello struct{}

type HelloAck struct {
	Instance  string `json:"instance"`
	Version   int    `json:"version"`
	MaxData   int    `json:"max_data"`
	MaxCtrl   int    `json:"max_control"`
	Reconnect bool   `json:"reconnect"`
}

type Start struct {
	Instance  string `json:"instance"`
	Execution string `json:"execution"`
	Secret    string `json:"secret"`
	Spec      Spec   `json:"spec"`
}

type Resume struct {
	Instance        string `json:"instance"`
	Execution       string `json:"execution"`
	Secret          string `json:"secret"`
	StdoutDelivered uint64 `json:"stdout_delivered"`
	StderrDelivered uint64 `json:"stderr_delivered"`
}

type StreamState struct {
	Base uint64 `json:"base"`
	End  uint64 `json:"end"`
}

type StdinState struct {
	Accepted    uint64 `json:"accepted"`
	Written     uint64 `json:"written"`
	FinRecorded bool   `json:"fin_recorded"`
	FinLength   uint64 `json:"fin_length"`
	PipeClosed  bool   `json:"pipe_closed"`
	Failure     string `json:"failure,omitempty"`
}

type ExitState struct {
	Code           *int       `json:"code,omitempty"`
	Signal         string     `json:"signal,omitempty"`
	StdoutLength   uint64     `json:"stdout_length"`
	StderrLength   uint64     `json:"stderr_length"`
	OutputComplete bool       `json:"output_complete"`
	Reason         string     `json:"reason,omitempty"`
	Stdin          StdinState `json:"stdin"`
}

type Ready struct {
	Instance   string      `json:"instance"`
	Execution  string      `json:"execution"`
	Generation uint64      `json:"generation"`
	State      string      `json:"state"`
	Stdin      StdinState  `json:"stdin"`
	Stdout     StreamState `json:"stdout"`
	Stderr     StreamState `json:"stderr"`
	Exit       *ExitState  `json:"exit,omitempty"`
	StartCount int         `json:"start_count"`
}

type Exit struct {
	State          string     `json:"state"`
	Code           *int       `json:"code,omitempty"`
	Signal         string     `json:"signal,omitempty"`
	StdoutLength   uint64     `json:"stdout_length"`
	StderrLength   uint64     `json:"stderr_length"`
	OutputComplete bool       `json:"output_complete"`
	Reason         string     `json:"reason,omitempty"`
	Stdin          StdinState `json:"stdin"`
}

type FinAck struct {
	Length uint64 `json:"length"`
	State  string `json:"state"` // recorded | pipe_closed | failed
	Error  string `json:"error,omitempty"`
}

type Cancel struct {
	Reason string `json:"reason"`
}

type CancelAck struct {
	State string `json:"state"`
}

type ErrorPayload struct {
	Code      Code   `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func ErrorFrame(code Code, msg string, retryable bool) Frame {
	p, _ := EncodeJSON(ErrorPayload{Code: code, Message: msg, Retryable: retryable})
	return Frame{Kind: KindError, Stream: StreamControl, Payload: p}
}
