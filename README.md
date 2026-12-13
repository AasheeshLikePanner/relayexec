# RelayExec

A reconnectable process pipe, written in Go.

If a connection drops halfway through sending stdin to a command, how do you resume without starting the command again or sending the same bytes twice?

I built RelayExec to explore this problem after reading about interrupted piped input in Tesser's remote execution model. The process belongs to a broker rather than a connection. A client can reconnect to the same execution and resume stdin, stdout and stderr from byte offsets.

## Try it

Requires Go 1.25.4.

```sh
go build -o relayexec ./cmd/relayexec
./relayexec demo --bytes 104857600 --seed 42
```

The demo launches a real child process, interrupts its connection twice and drops a FIN acknowledgement. It checks the input received by the child, the output received by the client, and the number of process launches using lengths, SHA-256 hashes and a child-side report.

To run a command yourself, start the broker in one terminal:

```sh
./relayexec broker --socket "$HOME/.relayexec/broker.sock"
```

Then, in another:

```sh
printf 'hello\n' | ./relayexec run --socket "$HOME/.relayexec/broker.sock" -- cat
```

Stdout and stderr remain separate, and ordinary child exit codes are propagated.

## How it works

```text
client                        broker
  stdin replay  ---- DATA ---> stdin log ---> child stdin
                <--- ACK ----
  stdout sink   <--- DATA ---- stdout log <-- child stdout
  stderr sink   <--- DATA ---- stderr log <-- child stderr
                ---- ACK --->
```

- The broker owns the child and its three OS pipes. Losing the transport does not immediately close stdin or kill the child.
- The client retains input until the broker acknowledges that it has accepted the bytes. On reconnect, the broker reports its accepted offset; already accepted input is not written again.
- Output is retained by the broker and replayed from the client's delivered offsets. Each output stream has its own cursor.
- FIN carries the final input length. Closing stdin is a protocol operation, not a side effect of a disconnected socket.
- Execution IDs make START idempotent while the broker retains the execution. A generation number fences older attachments. A changed broker identity or missing retained execution is reported as an unknown outcome rather than silently restarting the command.
- Replay logs have fixed byte capacities. Absolute credit windows provide backpressure; unavailable replay ranges produce explicit errors.

The distinction between **accepted**, **written to the child pipe**, and **consumed by the child** matters. An ACK confirms retention at the broker, not that the application consumed the bytes. RelayExec does not guarantee exactly-once application effects.

The protocol uses a 16-byte binary frame header, with DATA payloads up to 32 KiB. The implementation uses only the Go standard library.

## Measurements

Measured on an Apple M4 using local transports and Go 1.25.4. These are separate workloads, not one simultaneous test.

### Recovery during a 10 GiB transfer

```sh
./relayexec demo --bytes 10737418240
```

| Metric | Observed |
|---|---:|
| Stdin verified | 10 GiB |
| Stdout / stderr verified | 8 MiB / 1 MiB |
| Wall time | 12.437 s |
| Stdin throughput | 823.35 MiB/s |
| Connections / reconnects | 3 / 2 |
| Child launches | 1 |
| First cut to new connection | 7.88 ms |
| First cut to new output | 8.28 ms |

All three stream checks passed. This is a single loopback run with a fault proxy, not a WAN or SSH benchmark.

### Execution registry

```sh
./relayexec bench -mode registry -n 1000000 -buffer 4096
```

| Metric | Observed |
|---|---:|
| Logical records | 1,000,000 |
| Registration | 2.07M/s |
| Concurrent idempotent lookups (8 workers) | 14.44M/s |
| Heap increase per record | 183.6 bytes |
| Process RSS | 385.2 MiB |

The registry has 64 shards, lazy replay-buffer allocation and per-shard tombstone expiry queues. These records own no subprocesses or replay buffers. Lookup here means re-registering an existing identity, not reconnecting over the network.

### Concurrent execution

512 KiB stdin per real subprocess, with identical native and RelayExec workloads capped at 64 concurrent executions:

| Total executions | Native pipes | RelayExec |
|---|---:|---:|
| 500 | 522 ms | 3.191 s |
| 1,000 | 1.227 s | 8.803 s |

A separate synthetic workload completed 10,000 executions in 1.729 s, at an observed maximum concurrency of 256. Each verified 4 KiB of input and produced 4 KiB of output. RSS after the run was about 1.5 GiB.

```sh
./relayexec bench -mode diag -n 500 -bytes 524288 -maxactive 64
./relayexec bench -mode direct-mixed -n 500 -bytes 524288 -maxactive 64
./relayexec bench -mode synth -n 10000 -bytes 4096 -maxactive 256
./relayexec bench -mode storm -n 200 -bytes 262144
```

In the recorded 200-session storm, 159 sessions disconnected and resumed; all 200 completed. Recovery latency for the affected sessions was 5.36 ms median and 39.94 ms p99.

## A couple of things I learned

Transport multiplexing was slower in the equivalent 500-process experiment: 4.173 s with 16 lanes versus 3.088 s with dedicated connections. A single-lane configuration also deadlocked. I removed multiplexing rather than keeping an unhelpful second transport.

Linux CI exposed another interesting bug: an early child exit could be mistaken for a recorded FIN. The next reconnect disagreed with the broker's state, causing 1,334 connection attempts in five seconds. The [fix](https://github.com/AasheeshLikePanner/relayexec/commit/34b3cd397b0ea46e714b58f9a8d1a480036ff888) separates pipe closure from FIN acknowledgement and adds a regression check.

## Code

- [client](internal/client): reconnect loop, input retention and output delivery.
- [session](internal/session): process ownership, registry, lifecycle and attachment fencing.
- [replay](internal/replay): bounded, offset-addressed circular byte logs.
- [wire](internal/wire): frame codec and validation.
- [fault](internal/fault): deterministic connection cuts and dropped frames.

The [architecture notes](RELAYEXEC_ARCHITECTURE.md) and [prior art](docs/PRIOR_ART.md) cover the original design and related projects.

```sh
go test ./...
go test -race ./...
go test -shuffle=on -count=3 ./...
```

## Limitations

This is an independent prototype, not a Tesser integration or a production remote execution service.

The supported path uses a Unix socket; the benchmarks use loopback TCP. The experimental `bridge` and `ssh-demo` commands exist, but SSH recovery has not been verified. There is no TLS, multi-tenant isolation or interactive PTY support. Do not expose the broker to untrusted clients.

Recovery requires the original client and broker to retain their state and reconnect within the configured limits. The default broker reconnect grace is 120 seconds. There is no durable recovery after either process crashes.

Concurrent execution is still substantially slower than native pipes, and memory use is high at scale. The byte limits on replay logs are not a bound on total RSS. Mutation testing also found remaining coverage gaps around offset deduplication, FIN validation and partial pipe writes.

No license has been selected yet.
