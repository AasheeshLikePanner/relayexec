package session

import (
	"io"

	"relayexec/internal/wire"
)

// Endpoint is the process-free seam used by benchmarks and tests. It stands in
// for the child process while keeping everything else identical: the execution
// still owns real OS pipes, the same input/output pumps, the same replay logs,
// credit accounting, generation fencing and lifecycle transitions.
//
// An Endpoint is given the child ends of the relay's pipes. It must consume
// stdin until EOF, write its output, and then return; returning an error is
// equivalent to a nonzero child exit status. It must not close the files it is
// given: the execution closes them when Run returns.
//
// This is a seam for measuring protocol cost without subprocess cost. It is not
// a second execution engine and must never be used to claim real process
// execution.
type Endpoint interface {
	Run(stdin io.Reader, stdout, stderr io.Writer) error
}

// EndpointFactory builds the endpoint for a spec.
type EndpointFactory func(spec wire.Spec) Endpoint
