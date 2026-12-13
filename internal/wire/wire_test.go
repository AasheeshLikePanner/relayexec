package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	frames := []Frame{
		{Kind: KindHello, Stream: StreamControl},
		{Kind: KindHelloAck, Stream: StreamControl, Payload: []byte(`{"instance":"x"}`)},
		{Kind: KindStart, Stream: StreamControl, Payload: []byte(`{}`)},
		{Kind: KindResume, Stream: StreamControl, Payload: []byte(`{}`)},
		{Kind: KindReady, Stream: StreamControl, Payload: []byte(`{}`)},
		{Kind: KindData, Stream: StreamStdin, Offset: 7, Payload: []byte("hello")},
		{Kind: KindAck, Stream: StreamStdout, Offset: 9},
		{Kind: KindWindow, Stream: StreamStderr, Offset: 10},
		{Kind: KindFin, Stream: StreamStdin, Offset: 11},
		{Kind: KindFinAck, Stream: StreamStdin, Payload: []byte(`{"length":11}`)},
		{Kind: KindExit, Stream: StreamControl, Payload: []byte(`{}`)},
		{Kind: KindCancel, Stream: StreamControl, Payload: []byte(`{}`)},
		{Kind: KindCancelAck, Stream: StreamControl, Payload: []byte(`{}`)},
		{Kind: KindError, Stream: StreamControl, Payload: []byte(`{}`)},
	}
	for _, in := range frames {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, in); err != nil {
			t.Fatalf("%s write: %v", in.Kind, err)
		}
		out, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("%s read: %v", in.Kind, err)
		}
		if out.Kind != in.Kind || out.Stream != in.Stream || out.Offset != in.Offset || !bytes.Equal(out.Payload, in.Payload) {
			t.Fatalf("%s round trip = %+v, want %+v", in.Kind, out, in)
		}
	}
}

func header(version, kind, stream, flags byte, length uint32, offset uint64) []byte {
	b := make([]byte, HeaderSize)
	b[0], b[1], b[2], b[3] = version, kind, stream, flags
	binary.BigEndian.PutUint32(b[4:8], length)
	binary.BigEndian.PutUint64(b[8:16], offset)
	return b
}

func TestReadFrameRejectsBadHeadersBeforePayload(t *testing.T) {
	tests := []struct {
		name string
		hdr  []byte
		code Code
	}{
		{"version", header(2, byte(KindHello), 0, 0, 0, 0), CodeBadVersion},
		{"flags", header(1, byte(KindHello), 0, 1, 0, 0), CodeBadFlags},
		{"kind", header(1, 99, 0, 0, 0, 0), CodeBadKind},
		{"stream", header(1, byte(KindStart), 2, 0, 0, 0), CodeBadStream},
		{"control too large", header(1, byte(KindStart), 0, 0, MaxControlPayload+1, 0), CodeTooLarge},
		{"data empty", header(1, byte(KindData), 1, 0, 0, 0), CodeTooLarge},
		{"data too large", header(1, byte(KindData), 1, 0, MaxDataPayload+1, 0), CodeTooLarge},
		{"data offset overflow", header(1, byte(KindData), 1, 0, 1, math.MaxUint64), CodeBadOffset},
		{"ack payload", header(1, byte(KindAck), 1, 0, 1, 0), CodeMalformed},
		{"ack offset", header(1, byte(KindAck), 1, 0, 0, 0), ""},
		{"start offset", header(1, byte(KindStart), 0, 0, 0, 1), CodeBadOffset},
		{"fin stream", header(1, byte(KindFin), 2, 0, 0, 0), CodeBadStream},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadFrame(bytes.NewReader(tc.hdr))
			if tc.code == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			var pe *ProtocolError
			if !errors.As(err, &pe) || pe.Code != tc.code {
				t.Fatalf("err = %v, want code %s", err, tc.code)
			}
		})
	}
}

func TestReadFrameTruncated(t *testing.T) {
	f := Frame{Kind: KindData, Stream: StreamStdin, Offset: 3, Payload: []byte("abcdef")}
	var buf bytes.Buffer
	if err := WriteFrame(&buf, f); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	for _, n := range []int{1, 10, 15, 16, 17, 21} {
		_, err := ReadFrame(bytes.NewReader(full[:n]))
		if !errors.Is(err, ErrIncompleteFrame) {
			t.Fatalf("truncated at %d: err = %v, want ErrIncompleteFrame", n, err)
		}
	}
}

func TestWriterSerializesConcurrentFrames(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	const goroutines = 8
	const each = 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				_ = w.WriteFrame(Frame{Kind: KindData, Stream: StreamStdin, Offset: uint64(g*each + i), Payload: []byte{byte(g), byte(i)}})
			}
		}(g)
	}
	wg.Wait()
	seen := 0
	for {
		f, err := ReadFrame(&buf)
		if errors.Is(err, ErrIncompleteFrame) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if f.Kind != KindData || len(f.Payload) != 2 {
			t.Fatalf("interleaved frame: %+v", f)
		}
		seen++
	}
	if seen != goroutines*each {
		t.Fatalf("seen %d frames, want %d", seen, goroutines*each)
	}
}

func TestStrictJSON(t *testing.T) {
	var v struct {
		A int `json:"a"`
	}
	good := []byte(`{"a":1}`)
	if err := DecodeJSON(good, &v); err != nil || v.A != 1 {
		t.Fatalf("good decode: %v %+v", err, v)
	}
	bad := [][]byte{
		[]byte(``),
		[]byte(`null`),
		[]byte(`{"a":1}{"a":2}`),
		[]byte(`{"a":1,"b":2}`),
		[]byte(`{"a":`),
	}
	for _, b := range bad {
		if err := DecodeJSON(b, &v); err == nil {
			t.Fatalf("accepted bad JSON %q", b)
		}
	}
}

func TestSpecValidateAndDigest(t *testing.T) {
	s := Spec{Argv: []string{"/bin/echo", "hello"}, Cwd: "/tmp"}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	d1 := s.Digest()
	s2 := Spec{Argv: []string{"/bin/echo", "hello"}, Cwd: "/tmp"}
	if d1 != s2.Digest() {
		t.Fatal("digest should be stable")
	}
	s2.Argv[1] = "world"
	if d1 == s2.Digest() {
		t.Fatal("digest should change with argv")
	}
	bad := []Spec{
		{},
		{Argv: []string{"x"}, Cwd: "relative"},
		{Argv: []string{"x"}, Cwd: "/tmp\x00"},
		{Argv: []string{"x", "a\x00b"}, Cwd: "/tmp"},
	}
	for i, b := range bad {
		if err := b.Validate(); err == nil {
			t.Fatalf("bad spec %d accepted", i)
		}
	}
}

func TestIDs(t *testing.T) {
	id, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	if !ValidID(id) {
		t.Fatalf("generated invalid ID %q", id)
	}
	if ValidID("abc") || ValidID("ABCDEFABCDEFABCDEFABCDEFABCDEF12") {
		t.Fatal("accepted invalid ID")
	}
}

func FuzzReadFrame(f *testing.F) {
	f.Add([]byte{})
	f.Add(header(1, byte(KindHello), 0, 0, 0, 0))
	var buf bytes.Buffer
	_ = WriteFrame(&buf, Frame{Kind: KindData, Stream: StreamStdin, Offset: 1, Payload: []byte("hello")})
	f.Add(buf.Bytes())
	f.Fuzz(func(t *testing.T, b []byte) {
		fr, err := ReadFrame(bytes.NewReader(b))
		if err != nil {
			return
		}
		if err := fr.Validate(); err != nil {
			t.Fatalf("reader returned invalid frame: %v", err)
		}
		if len(fr.Payload) > MaxDataPayload {
			t.Fatalf("oversized payload %d", len(fr.Payload))
		}
	})
}

func TestWriteFramePartialWriter(t *testing.T) {
	f := Frame{Kind: KindData, Stream: StreamStdin, Offset: 0, Payload: []byte("hello")}
	w := &oneByteWriter{}
	if err := WriteFrame(w, f); err != nil {
		t.Fatal(err)
	}
	if w.buf.Len() != HeaderSize+len(f.Payload) {
		t.Fatalf("wrote %d bytes", w.buf.Len())
	}
}

type oneByteWriter struct{ buf bytes.Buffer }

func (w *oneByteWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return w.buf.Write(p[:1])
}

var _ io.Writer = (*oneByteWriter)(nil)
