package session

import (
	"errors"
	"fmt"
	"log"
	"time"
)

// Config holds broker capacities and deadlines. All capacities are bytes of
// retained payload, not total process memory.
type Config struct {
	InstanceID string

	InputCapacity  int
	OutputCapacity int

	MaxLive    int
	MaxRecords int
	MaxConns   int

	ReconnectGrace    time.Duration
	ExecutionDeadline time.Duration
	DrainDeadline     time.Duration
	RetentionTTL      time.Duration
	TombstoneTTL      time.Duration
	HandshakeTimeout  time.Duration
	WriteTimeout      time.Duration
	KeepAliveInterval time.Duration
	IdleTimeout       time.Duration
	TerminalLinger    time.Duration
	MaxWindowAhead    uint64
	AggregateBudget   int64
	SweepInterval     time.Duration
	// CoalesceBytes and CoalesceDelay bound how long the output pump waits for a
	// fragmented stream to accumulate before framing it. A child pipe splits a
	// large write across scheduling slices, so without this every small read
	// becomes its own DATA frame and one socket write.
	CoalesceBytes int
	CoalesceDelay time.Duration
	// Endpoint, when set, replaces the OS child process with an in-process
	// endpoint. Everything else in the execution path is unchanged. It exists for
	// benchmarks and tests that need protocol cost without subprocess cost, and
	// results produced with it are never reported as real process execution.
	Endpoint EndpointFactory

	Logger *log.Logger
}

func DefaultConfig() Config {
	return Config{
		InputCapacity:     256 << 10,
		OutputCapacity:    256 << 10,
		MaxLive:           32,
		MaxRecords:        1024,
		MaxConns:          128,
		ReconnectGrace:    120 * time.Second,
		ExecutionDeadline: 0,
		DrainDeadline:     2 * time.Second,
		RetentionTTL:      5 * time.Minute,
		TombstoneTTL:      10 * time.Minute,
		HandshakeTimeout:  5 * time.Second,
		WriteTimeout:      10 * time.Second,
		KeepAliveInterval: 30 * time.Second,
		IdleTimeout:       90 * time.Second,
		TerminalLinger:    5 * time.Second,
		MaxWindowAhead:    16 << 20,
		AggregateBudget:   64 << 20,
		SweepInterval:     30 * time.Second,
		CoalesceBytes:     16 << 10,
		CoalesceDelay:     2 * time.Millisecond,
	}
}

func (c *Config) normalize() error {
	if c.InputCapacity <= 0 || c.OutputCapacity <= 0 {
		return errors.New("session: capacities must be positive")
	}
	if c.InputCapacity > 64<<20 || c.OutputCapacity > 64<<20 {
		return errors.New("session: capacities above 64 MiB are not supported")
	}
	if c.MaxLive <= 0 || c.MaxRecords < c.MaxLive || c.MaxConns <= 0 {
		return errors.New("session: invalid session/record limits")
	}
	if c.ReconnectGrace < 0 || c.ExecutionDeadline < 0 || c.DrainDeadline < 0 || c.RetentionTTL < 0 || c.TombstoneTTL < 0 {
		return errors.New("session: deadlines cannot be negative")
	}
	if c.AggregateBudget <= 0 {
		c.AggregateBudget = 64 << 20
	}
	perSession := int64(c.InputCapacity) + 2*int64(c.OutputCapacity)
	if perSession*int64(c.MaxLive) > c.AggregateBudget {
		return fmt.Errorf("session: %d live sessions x %d buffer bytes exceed aggregate budget %d", c.MaxLive, perSession, c.AggregateBudget)
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = 5 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 10 * time.Second
	}
	if c.KeepAliveInterval <= 0 {
		c.KeepAliveInterval = 30 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 3 * c.KeepAliveInterval
	}
	if c.TerminalLinger < 0 {
		c.TerminalLinger = 0
	}
	if c.MaxWindowAhead == 0 {
		c.MaxWindowAhead = 16 << 20
	}
	if c.SweepInterval <= 0 {
		c.SweepInterval = 30 * time.Second
	}
	if c.CoalesceBytes < 0 {
		c.CoalesceBytes = 0
	}
	if c.CoalesceDelay < 0 {
		c.CoalesceDelay = 0
	}
	if c.Logger == nil {
		c.Logger = log.New(discard{}, "", 0)
	}
	return nil
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
