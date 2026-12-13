package session

import (
	"sync"
	"sync/atomic"
	"time"

	"relayexec/internal/wire"
)

// The registry maps execution identities to retained state. It is deliberately
// not one map behind one mutex: lookups and registrations fan out over 64
// shards so unrelated sessions never contend, records hold no process or
// buffers until they are actually used, and expiry is a per-shard FIFO instead
// of a full-map scan.
const registryShards = 64

const (
	recLive uint8 = iota
	recTombstone
)

// record is the compact per-session registry entry. exec is nil for a logical
// record that has never owned a process.
type record struct {
	id     string
	secret string
	digest string
	exec   *Execution
	state  uint8
	at     time.Time
	next   *record // intrusive expiry queue link
}

type shard struct {
	mu      sync.Mutex
	records map[string]*record
	live    int
	head    *record
	tail    *record
}

type registry struct {
	broker      *Broker
	shards      [registryShards]shard
	closed      atomic.Bool
	liveCount   atomic.Int64
	recordCount atomic.Int64
}

// RegistryStats separates the three populations that must never be conflated:
// logical records, records owning a live process, and retained tombstones.
type RegistryStats struct {
	Records    int64
	Live       int64
	Tombstoned int64
}

func newRegistry(b *Broker) *registry {
	r := &registry{broker: b}
	for i := range r.shards {
		r.shards[i].records = make(map[string]*record, 64)
	}
	return r
}

func shardFor(id string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(id); i++ {
		h ^= uint32(id[i])
		h *= 16777619
	}
	return h % registryShards
}

func (r *registry) shard(id string) *shard { return &r.shards[shardFor(id)] }

// reserveStart atomically reserves an execution identity before any process is
// launched. Existing matching records attach to retained state; conflicting
// secrets or specs are rejected. A logical record is upgraded in place without
// ever launching twice.
func (r *registry) reserveStart(id, secret string, spec wire.Spec) (*Execution, bool, error) {
	now := time.Now()
	if r.recordCount.Load() >= int64(r.broker.cfg.MaxRecords) {
		r.sweepOnce(now)
	}
	sh := r.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if r.closed.Load() {
		return nil, false, wire.ProtoErr(wire.CodeClosed, "broker is shutting down", true)
	}
	if rec := sh.records[id]; rec != nil {
		if rec.state == recTombstone {
			return nil, false, wire.ProtoErr(wire.CodeUnknownOutcome, "execution tombstone retained; refusing to launch again", false)
		}
		if !wire.ConstantTimeEqual(rec.secret, secret) {
			return nil, false, wire.ProtoErr(wire.CodeUnauthorized, "execution secret does not match", false)
		}
		if rec.digest != spec.Digest() {
			return nil, false, wire.ProtoErr(wire.CodeSpecConflict, "execution already exists with a different command", false)
		}
		if rec.exec != nil {
			return rec.exec, false, nil
		}
		if r.liveCount.Load() >= int64(r.broker.cfg.MaxLive) {
			return nil, false, wire.ProtoErr(wire.CodeResource, "live execution limit reached", true)
		}
		ex, err := newExecution(r.broker, spec, id, secret)
		if err != nil {
			return nil, false, wire.ProtoErr(wire.CodeResource, "cannot allocate execution buffers", true)
		}
		rec.exec = ex
		rec.state = recLive
		sh.live++
		r.liveCount.Add(1)
		return ex, true, nil
	}
	if r.liveCount.Load() >= int64(r.broker.cfg.MaxLive) {
		return nil, false, wire.ProtoErr(wire.CodeResource, "live execution limit reached", true)
	}
	ex, err := newExecution(r.broker, spec, id, secret)
	if err != nil {
		return nil, false, wire.ProtoErr(wire.CodeResource, "cannot allocate execution buffers", true)
	}
	sh.records[id] = &record{id: id, secret: secret, digest: ex.digest, exec: ex, state: recLive, at: now}
	sh.live++
	r.liveCount.Add(1)
	r.recordCount.Add(1)
	return ex, true, nil
}

// reserveLogical registers a process-less record. It allocates no replay
// buffers and no goroutine, which is what makes very large logical session
// counts practical.
func (r *registry) reserveLogical(id, secret string, spec wire.Spec) error {
	if !wire.ValidID(id) || !wire.ValidID(secret) {
		return wire.ProtoErr(wire.CodeMalformed, "invalid execution id or secret", false)
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	now := time.Now()
	if r.recordCount.Load() >= int64(r.broker.cfg.MaxRecords) {
		r.sweepOnce(now)
	}
	sh := r.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if r.closed.Load() {
		return wire.ProtoErr(wire.CodeClosed, "broker is shutting down", true)
	}
	if rec := sh.records[id]; rec != nil {
		if rec.state == recTombstone {
			return wire.ProtoErr(wire.CodeUnknownOutcome, "execution tombstone retained", false)
		}
		if !wire.ConstantTimeEqual(rec.secret, secret) {
			return wire.ProtoErr(wire.CodeUnauthorized, "execution secret does not match", false)
		}
		return nil
	}
	sh.records[id] = &record{id: id, secret: secret, digest: spec.Digest(), state: recLive, at: now}
	r.recordCount.Add(1)
	return nil
}

func (r *registry) resume(id, secret string) (*Execution, error) {
	sh := r.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	rec := sh.records[id]
	if rec == nil {
		return nil, wire.ProtoErr(wire.CodeUnknownOutcome, "execution is unknown to this broker instance", false)
	}
	if rec.state == recTombstone {
		return nil, wire.ProtoErr(wire.CodeUnknownOutcome, "execution has expired; refusing to resume", false)
	}
	if !wire.ConstantTimeEqual(rec.secret, secret) {
		return nil, wire.ProtoErr(wire.CodeUnauthorized, "execution secret does not match", false)
	}
	if rec.exec == nil {
		return nil, wire.ProtoErr(wire.CodeUnknownOutcome, "execution never owned a process", false)
	}
	return rec.exec, nil
}

// expire converts a finished execution into a tombstone and returns its buffers.
func (r *registry) expire(e *Execution) {
	sh := r.shard(e.id)
	sh.mu.Lock()
	rec := sh.records[e.id]
	if rec == nil || rec.exec != e || r.closed.Load() {
		sh.mu.Unlock()
		return
	}
	e.retire()
	rec.exec = nil
	rec.state = recTombstone
	rec.at = time.Now()
	if sh.live > 0 {
		sh.live--
	}
	r.liveCount.Add(-1)
	sh.enqueue(rec)
	sh.mu.Unlock()
	e.releaseRetained()
}

func (s *shard) enqueue(rec *record) {
	rec.next = nil
	if s.tail == nil {
		s.head, s.tail = rec, rec
		return
	}
	s.tail.next = rec
	s.tail = rec
}

// sweepOnce drops expired tombstones from every shard. It takes one shard lock
// at a time, so it never blocks unrelated lookups and never holds two locks.
func (r *registry) sweepOnce(now time.Time) {
	ttl := r.broker.cfg.TombstoneTTL
	if ttl <= 0 {
		return
	}
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.Lock()
		var dropped int64
		for sh.head != nil && now.Sub(sh.head.at) >= ttl {
			rec := sh.head
			sh.head = rec.next
			if sh.head == nil {
				sh.tail = nil
			}
			rec.next = nil
			if cur := sh.records[rec.id]; cur == rec && rec.state == recTombstone {
				delete(sh.records, rec.id)
				dropped++
			}
		}
		sh.mu.Unlock()
		if dropped > 0 {
			r.recordCount.Add(-dropped)
		}
	}
}

// sweepLoop removes expired tombstones periodically so retention work does not
// depend on new traffic arriving.
func (r *registry) sweepLoop(stop <-chan struct{}, interval time.Duration) {
	if interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-t.C:
			r.sweepOnce(now)
		}
	}
}

func (r *registry) stats() RegistryStats {
	records := r.recordCount.Load()
	live := r.liveCount.Load()
	return RegistryStats{Records: records, Live: live, Tombstoned: records - live}
}

func (r *registry) shutdownAll() {
	r.closed.Store(true)
	var execs []*Execution
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.Lock()
		for _, rec := range sh.records {
			if rec.exec != nil {
				execs = append(execs, rec.exec)
			}
		}
		sh.mu.Unlock()
	}
	for _, e := range execs {
		e.shutdown()
	}
}

// RegistryStats reports record populations; see RegistryStats.
func (b *Broker) RegistryStats() RegistryStats { return b.reg.stats() }

// ReserveLogicalRecord registers a session identity that owns no process and no
// buffers. It exists so callers and scale tests can reserve identities before a
// process is launched; a later START with the same id upgrades the record in
// place without launching twice.
func (b *Broker) ReserveLogicalRecord(id, secret string, spec wire.Spec) error {
	return b.reg.reserveLogical(id, secret, spec)
}

// releaseRetained returns a finished execution's replay buffers.
func (e *Execution) releaseRetained() {
	e.mu.Lock()
	if e.input.log != nil {
		e.input.log.Release()
	}
	if e.stdout.log != nil {
		e.stdout.log.Release()
	}
	if e.stderr.log != nil {
		e.stderr.log.Release()
	}
	e.mu.Unlock()
}
