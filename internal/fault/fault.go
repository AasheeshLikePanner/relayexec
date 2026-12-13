// Package fault is a deterministic, test-only transport wrapper.
//
// It forwards the RelayExec byte stream between a client and a broker and can
// drop complete frames or abort the connection at an exact forwarded-byte
// count. Rules are keyed by frame kind and 1-based occurrence, so the same
// traffic always produces the same fault schedule.
package fault

import (
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"time"

	"relayexec/internal/wire"
)

var errInjectedCut = errors.New("fault: injected transport cut")

// Drop discards the Occurrence-th matching frame (1-based, per direction).
// Stream 0 matches any stream.
type Drop struct {
	Kind       wire.Kind
	Stream     uint8
	Occurrence int
}

// Event records one injected fault.
type Event struct {
	Direction string
	Action    string // "drop" or "cut"
	Kind      wire.Kind
	Offset    uint64
	Detail    string
	At        time.Time
}

// Config describes one connection's fault schedule.
type Config struct {
	DropClientToBroker     []Drop
	DropBrokerToClient     []Drop
	CutAfterClientToBroker int64
	CutAfterBrokerToClient int64
	// OnFault is called for every injected fault. It must not block.
	OnFault func(Event)
}

// Proxy is a net.Conn for the client side of an injected connection. Closing it
// closes both sides of the underlying transport.
type Proxy struct {
	inner  net.Conn
	client net.Conn
	cfg    Config
	once   sync.Once
	mu     sync.Mutex
	events []Event
}

// New wraps inner with the given fault schedule and returns the client endpoint.
func New(inner net.Conn, cfg Config) *Proxy {
	clientSide, pumpSide := net.Pipe()
	p := &Proxy{inner: inner, client: clientSide, cfg: cfg}
	go p.forward(pumpSide, inner, "client->broker", cfg.CutAfterClientToBroker, cfg.DropClientToBroker)
	go p.forward(inner, pumpSide, "broker->client", cfg.CutAfterBrokerToClient, cfg.DropBrokerToClient)
	return p
}

// Events returns the injected faults in occurrence order.
func (p *Proxy) Events() []Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Event, len(p.events))
	copy(out, p.events)
	return out
}

func (p *Proxy) Close() error {
	p.shutdown()
	return nil
}

func (p *Proxy) shutdown() {
	p.once.Do(func() {
		_ = p.inner.Close()
		_ = p.client.Close()
	})
}

func (p *Proxy) Read(b []byte) (int, error)  { return p.client.Read(b) }
func (p *Proxy) Write(b []byte) (int, error) { return p.client.Write(b) }

func (p *Proxy) LocalAddr() net.Addr                { return p.client.LocalAddr() }
func (p *Proxy) RemoteAddr() net.Addr               { return p.client.RemoteAddr() }
func (p *Proxy) SetDeadline(t time.Time) error      { return p.client.SetDeadline(t) }
func (p *Proxy) SetReadDeadline(t time.Time) error  { return p.client.SetReadDeadline(t) }
func (p *Proxy) SetWriteDeadline(t time.Time) error { return p.client.SetWriteDeadline(t) }

func (p *Proxy) note(e Event) {
	e.At = time.Now()
	p.mu.Lock()
	p.events = append(p.events, e)
	p.mu.Unlock()
	if p.cfg.OnFault != nil {
		p.cfg.OnFault(e)
	}
}

func (p *Proxy) forward(from, to net.Conn, dir string, cut int64, drops []Drop) {
	defer p.shutdown()
	d := &direction{proxy: p, to: to, dir: dir, cut: cut, drops: drops, seen: make(map[wire.Kind]int)}
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			if ferr := d.feed(buf[:n]); ferr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

type direction struct {
	proxy     *Proxy
	to        net.Conn
	dir       string
	cut       int64
	drops     []Drop
	seen      map[wire.Kind]int
	forwarded int64
	pending   []byte
}

// feed parses complete frames out of pending data, applying drops and the byte
// cut. A truncated frame stays pending until the transport ends.
func (d *direction) feed(p []byte) error {
	d.pending = append(d.pending, p...)
	for {
		if len(d.pending) < wire.HeaderSize {
			return nil
		}
		hdr := d.pending[:wire.HeaderSize]
		kind := wire.Kind(hdr[1])
		length := binary.BigEndian.Uint32(hdr[4:8])
		limit := uint32(wire.MaxControlPayload)
		if kind == wire.KindData {
			limit = wire.MaxDataPayload
		}
		if hdr[0] != wire.Version || kind < wire.KindHello || kind > wire.KindError ||
			length > limit || (kind == wire.KindData && length == 0) {
			return d.raw()
		}
		total := wire.HeaderSize + int(length)
		if len(d.pending) < total {
			return nil
		}
		frame := d.pending[:total]
		d.pending = d.pending[total:]
		if d.shouldDrop(kind, hdr[2]) {
			d.proxy.note(Event{
				Direction: d.dir,
				Action:    "drop",
				Kind:      kind,
				Offset:    binary.BigEndian.Uint64(hdr[8:16]),
			})
			continue
		}
		if err := d.write(frame, kind); err != nil {
			return err
		}
	}
}

// raw forwards whatever is buffered when the bytes do not look like protocol
// framing, and clears the buffer so nothing is forwarded twice.
func (d *direction) raw() error {
	p := d.pending
	d.pending = nil
	return d.write(p, 0)
}

func (d *direction) shouldDrop(kind wire.Kind, stream uint8) bool {
	d.seen[kind]++
	for _, r := range d.drops {
		if r.Kind == kind && r.Occurrence == d.seen[kind] {
			if r.Stream == 0 || r.Stream == stream {
				return true
			}
		}
	}
	return false
}

func (d *direction) write(p []byte, kind wire.Kind) error {
	if d.cut > 0 {
		remain := d.cut - d.forwarded
		if remain <= 0 {
			d.proxy.note(Event{Direction: d.dir, Action: "cut", Kind: kind, Detail: "no bytes forwarded"})
			return errInjectedCut
		}
		if int64(len(p)) > remain {
			p = p[:remain]
			if err := writeFull(d.to, p); err != nil {
				return err
			}
			d.forwarded += int64(len(p))
			d.proxy.note(Event{
				Direction: d.dir,
				Action:    "cut",
				Kind:      kind,
				Detail:    "mid-frame",
			})
			return errInjectedCut
		}
	}
	if err := writeFull(d.to, p); err != nil {
		return err
	}
	d.forwarded += int64(len(p))
	if d.cut > 0 && d.forwarded >= d.cut {
		d.proxy.note(Event{Direction: d.dir, Action: "cut", Kind: kind, Detail: "frame boundary"})
		return errInjectedCut
	}
	return nil
}

func writeFull(w net.Conn, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("fault: no write progress")
		}
	}
	return nil
}
