package wire

import "sync/atomic"

// Counters measure protocol traffic without wrapping connections, which would
// hide the buffersWriter interface and silently turn writev into sequential
// writes. They are disabled unless a benchmark installs them.
type Counters struct {
	DecodedData    atomic.Uint64
	DecodedControl atomic.Uint64
	DecodedBytes   atomic.Uint64
	EncodedFrames  atomic.Uint64
	EncodedBytes   atomic.Uint64
}

var activeCounters atomic.Pointer[Counters]

// SetCounters installs c as the process-wide counter sink, or clears it with nil.
func SetCounters(c *Counters) { activeCounters.Store(c) }

func countDecoded(f Frame) {
	c := activeCounters.Load()
	if c == nil {
		return
	}
	if f.Kind == KindData {
		c.DecodedData.Add(1)
	} else {
		c.DecodedControl.Add(1)
	}
	c.DecodedBytes.Add(uint64(len(f.Payload)))
}

func countEncoded(n int) {
	c := activeCounters.Load()
	if c == nil {
		return
	}
	c.EncodedFrames.Add(1)
	c.EncodedBytes.Add(uint64(n))
}
