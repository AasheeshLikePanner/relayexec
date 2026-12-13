package wire

import (
	"bytes"
	"io"
	"net"
	"testing"
)

func benchPayload(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(i)
	}
	return p
}

var frameSizes = []int{64, 256, 1 << 10, 4 << 10, 16 << 10, 32 << 10, 64 << 10}

func BenchmarkEncodeFrame(b *testing.B) {
	for _, n := range frameSizes {
		f := Frame{Kind: KindData, Stream: StreamStdout, Offset: 1 << 20, Payload: benchPayload(n)}
		b.Run(sizeName(n), func(b *testing.B) {
			var buf bytes.Buffer
			b.SetBytes(int64(n))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				buf.Reset()
				if err := WriteFrame(&buf, f); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDecodeFrame measures a full frame decode from pre-encoded bytes,
// which is the broker's and client's read path with no syscalls involved.
func BenchmarkDecodeFrame(b *testing.B) {
	for _, n := range frameSizes {
		f := Frame{Kind: KindData, Stream: StreamStdout, Offset: 1 << 20, Payload: benchPayload(n)}
		var buf bytes.Buffer
		if err := WriteFrame(&buf, f); err != nil {
			b.Fatal(err)
		}
		raw := buf.Bytes()
		b.Run(sizeName(n), func(b *testing.B) {
			r := bytes.NewReader(raw)
			b.SetBytes(int64(n))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				r.Reset(raw)
				if _, err := ReadFrame(r); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPipeRoundTrip is the smallest realistic transport test: one write and
// one read per frame over an in-memory pipe, still isolating codec from TCP.
func BenchmarkPipeRoundTrip(b *testing.B) {
	for _, n := range []int{1 << 10, 4 << 10, 32 << 10} {
		b.Run(sizeName(n), func(b *testing.B) {
			c1, c2 := net.Pipe()
			defer c1.Close()
			defer c2.Close()
			f := Frame{Kind: KindData, Stream: StreamStdout, Offset: 0, Payload: benchPayload(n)}
			go func() {
				for i := 0; i < b.N; i++ {
					if err := WriteFrame(c2, f); err != nil {
						return
					}
				}
				_ = c2.Close()
			}()
			b.SetBytes(int64(n))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := ReadFrame(c1); err != nil {
					if err == io.EOF {
						break
					}
					b.Fatal(err)
				}
			}
		})
	}
}

func sizeName(n int) string {
	switch n {
	case 1 << 10:
		return "1KiB"
	case 4 << 10:
		return "4KiB"
	case 16 << 10:
		return "16KiB"
	case 32 << 10:
		return "32KiB"
	case 64 << 10:
		return "64KiB"
	}
	return itoa(n) + "B"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
