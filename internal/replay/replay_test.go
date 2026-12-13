package replay

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"
)

func TestBasics(t *testing.T) {
	l, err := New(8)
	if err != nil {
		t.Fatal(err)
	}
	if l.Cap() != 8 || l.Available() != 8 {
		t.Fatalf("cap=%d avail=%d", l.Cap(), l.Available())
	}
	if err := l.Append([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	base, end := l.Bounds()
	if base != 0 || end != 3 {
		t.Fatalf("bounds %d..%d", base, end)
	}
	buf := make([]byte, 10)
	n, err := l.ReadAt(0, buf)
	if err != nil || n != 3 || string(buf[:n]) != "abc" {
		t.Fatalf("read = %d %v %q", n, err, buf[:n])
	}
	if n, err := l.ReadAt(3, buf); err != nil || n != 0 {
		t.Fatalf("read at end = %d %v", n, err)
	}
	if err := l.Ack(2); err != nil {
		t.Fatal(err)
	}
	base, end = l.Bounds()
	if base != 2 || end != 3 || l.Len() != 1 {
		t.Fatalf("after ack %d..%d len=%d", base, end, l.Len())
	}
	if _, err := l.ReadAt(1, buf); !errors.Is(err, ErrRange) {
		t.Fatalf("read below base: %v", err)
	}
	if err := l.Append([]byte("defghij")); err != nil {
		t.Fatal(err)
	}
	// Wrapped: retained bytes are cdefghij.
	n, err = l.ReadAt(2, buf[:8])
	if err != nil || n != 8 || string(buf[:n]) != "cdefghij" {
		t.Fatalf("wrapped read = %d %v %q", n, err, buf[:n])
	}
	if err := l.Append([]byte("x")); !errors.Is(err, ErrFull) {
		t.Fatalf("append full: %v", err)
	}
}

func TestNoUnackedEviction(t *testing.T) {
	l, _ := New(4)
	if err := l.Append([]byte("abcd")); err != nil {
		t.Fatal(err)
	}
	if err := l.Ack(1); err != nil {
		t.Fatal(err)
	}
	if err := l.Ack(0); !errors.Is(err, ErrRange) {
		t.Fatalf("backwards ack: %v", err)
	}
	if err := l.Ack(5); !errors.Is(err, ErrRange) {
		t.Fatalf("ahead ack: %v", err)
	}
	if err := l.Append([]byte("e")); err != nil {
		t.Fatal(err)
	}
	// Full again: bcd + e = 4.
	if err := l.Append([]byte("g")); !errors.Is(err, ErrFull) {
		t.Fatalf("expected full, got %v", err)
	}
}

func TestModel(t *testing.T) {
	const cap = 37
	l, _ := New(cap)
	rng := rand.New(rand.NewSource(42))
	var retained []byte
	var base, end uint64
	for step := 0; step < 20000; step++ {
		switch rng.Intn(100) {
		case 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44:
			n := rng.Intn(12)
			p := make([]byte, n)
			rng.Read(p)
			err := l.Append(p)
			if len(p) > cap-len(retained) {
				if !errors.Is(err, ErrFull) {
					t.Fatalf("step %d: append %d with %d retained: %v", step, n, len(retained), err)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: append: %v", step, err)
				}
				retained = append(retained, p...)
				end += uint64(n)
			}
		case 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59:
			if len(retained) == 0 {
				continue
			}
			drop := rng.Intn(len(retained) + 1)
			if err := l.Ack(base + uint64(drop)); err != nil {
				t.Fatalf("step %d: ack: %v", step, err)
			}
			retained = retained[drop:]
			base += uint64(drop)
		default:
			off := base
			if len(retained) > 0 {
				off = base + uint64(rng.Intn(len(retained)+1))
			}
			want := retained[off-base:]
			n := rng.Intn(len(want) + 5)
			buf := make([]byte, n)
			got, err := l.ReadAt(off, buf)
			if err != nil {
				t.Fatalf("step %d: read: %v", step, err)
			}
			if got != min(n, len(want)) {
				t.Fatalf("step %d: n=%d want %d", step, got, min(n, len(want)))
			}
			if !bytes.Equal(buf[:got], want[:got]) {
				t.Fatalf("step %d: data mismatch", step)
			}
		}
		lb, le := l.Bounds()
		if lb != base || le != end || l.Len() != len(retained) {
			t.Fatalf("step %d: state %d..%d len=%d want %d..%d len=%d", step, lb, le, l.Len(), base, end, len(retained))
		}
		if l.Len() > l.Cap() {
			t.Fatalf("step %d: over capacity", step)
		}
	}
}

func TestTinyCapacity(t *testing.T) {
	l, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		b := []byte{byte(i)}
		if err := l.Append(b); err != nil {
			t.Fatal(err)
		}
		var out [1]byte
		if n, err := l.ReadAt(uint64(i), out[:]); err != nil || n != 1 || out[0] != byte(i) {
			t.Fatalf("%d: %d %v %v", i, n, err, out)
		}
		if err := l.Ack(uint64(i + 1)); err != nil {
			t.Fatal(err)
		}
	}
}

func FuzzLog(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, uint8(3))
	f.Fuzz(func(t *testing.T, data []byte, capHint uint8) {
		capacity := int(capHint%16) + 1
		l, _ := New(capacity)
		for i, b := range data {
			err := l.Append([]byte{b})
			if err == nil {
				if l.Len() > capacity {
					t.Fatal("over capacity")
				}
				if i%3 == 0 {
					base, _ := l.Bounds()
					if err := l.Ack(base + 1); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		base, end := l.Bounds()
		if base > end {
			t.Fatal("base > end")
		}
		if end-base > uint64(capacity) {
			t.Fatal("retained range over capacity")
		}
	})
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
