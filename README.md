# RelayExec

A reconnectable, non-interactive **process pipe** in Go. When the transport
between a client and a remote process dies, the process keeps running and its
input resumes at an acknowledged byte offset instead of being cut.

RelayExec is an **independent prototype** motivated by a limitation Tesser
documents: a dropped SSH connection cuts the piped input of a remote command.
It is not an official Tesser integration, and no Tesser code was modified.

Status: reference implementation for local transports (Unix socket and loopback
TCP). Not production ready, not authenticated beyond local socket permissions,
and not network-exposed. See [Limitations](#limitations).

## The problem

A remote command that consumes stdin is bound to the connection carrying that
stdin. If the connection drops mid-transfer, bytes already handed to the
transport but not yet consumed are lost, and the reader cannot distinguish "I
sent it" from "the process received it". Retrying from zero re-delivers bytes the
process already consumed; retrying from an unverified cursor tears the stream.

RelayExec separates three things ordinary pipes conflate:

- **process lifetime**, owned by the broker, not by any connection;
- **input retention**, owned by the client until the broker acknowledges it;
- **delivery progress**, owned by the client's sink cursor.

## Guarantees

- One real `exec.Cmd` child with three independent binary pipes. No PTY.
- Stdin is retained client-side until the broker ACKs it. After a reconnect the
  client trims its retransmission against the broker's accepted offset, so the
  child sees each byte once.
- Output resumes from the client's **delivered** cursor. Bytes already written to
  a sink are never replayed.
- FIN is a protocol message carrying an exact final length, independent of socket
  EOF. Transport EOF never closes the child's stdin.
- START is idempotent and carries a broker instance identity. A lost START reply
  or reconnect attaches to the same execution. A different broker instance yields
  an explicit **unknown outcome**, never a second launch.
- Bounded byte logs with explicit retention gaps; no unbounded catch-up buffer.
- One live attachment per execution, fenced by generation. A stale connection
  cannot append input or advance an offset.

Vocabulary used strictly: **accepted** (retained by the broker), **written**
(written to the OS pipe), **delivered** (written to the client's sink),
**completed** (child exited, both output pipes drained, output delivered). A
successful write into an OS pipe does not prove the child consumed the bytes, and
RelayExec never claims otherwise.

Exit status of `relayexec run` is the child's code. `255` means protocol failure,
unknown outcome or signal. `--json` writes the structured result to stderr; child
stdout and stderr are never mixed with diagnostics.

## Quick start

```sh
go build -o relayexec ./cmd/relayexec

# Terminal 1 — broker owns processes; it outlives any client connection.
./relayexec broker --socket "$HOME/.relayexec/broker.sock"

# Terminal 2 — run a command through the pipe.
./relayexec run --socket "$HOME/.relayexec/broker.sock" -- cat

# Fault demonstration: real child, real transport, deliberate cuts, independent hashes.
./relayexec demo --bytes 104857600 --seed 42
```

`demo` starts an in-process broker on loopback TCP, launches
`relayexec testproc mixed` as a real child, streams deterministic input, cuts the
first connection mid-DATA, drops a FIN_ACK and cuts a second connection
mid-output, then verifies SHA-256 and length for stdin, stdout and stderr on both
sides. It exits non-zero if any check fails.

## Protocol (v1)

Fixed 16-byte header: version, kind, stream, flags, payload length (u32 BE),
offset (u64 BE). DATA ≤ 32 KiB, control ≤ 16 KiB.

HELLO/HELLO_ACK establish broker identity before START/RESUME. Streams: `0`
control, `1` stdin, `2` stdout, `3` stderr. START carries a client-generated
execution ID and resume secret; RESUME carries delivered output cursors. ACK is
cumulative for stdin (accepted) and for output (delivered); WINDOW is absolute
credit; FIN carries the final input length; EXIT carries child status, final
output lengths and input state.

State is guarded per execution. No network or child I/O happens while the owner
lock is held. One writer goroutine serializes frames per connection; ACK/WINDOW
updates are coalesced to their latest values. Input notifications, output
capacity notifications and lifecycle notifications use separate condition
variables, so an event only wakes the stage that can act on it.

## Measured results

Apple M4 (darwin/arm64), Go 1.25.4, all processes local. Single runs unless
noted. These are observations on one machine, not a comparison to any other tool.

**Large transfer with forced disconnections** (`demo --bytes 10737418240`):

| | |
|---|---|
| stdin produced / accepted / written | 10737418240 / 10737418240 / 10737418240 |
| throughput | 823.35 MiB/s (12.437 s) |
| child launches | 1 |
| connections / attachments / reconnects | 3 / 3 / 2 |
| reconnect dial latency after cut | 7.88 ms |
| recovery to first new output byte | 8.28 ms |
| stdin/stdout/stderr SHA-256 and lengths | all match on both sides |

**Real subprocesses**, 512 KiB stdin each, admission capped at 64 concurrent:

| Executions | Native pipes | RelayExec | Ratio |
|---|---|---|---|
| 500 | 522 ms | 3.191 s | 6.1× |
| 1,000 | 1.227 s | 8.803 s | 7.2× |

Per-session latency: 500 executions p50 310 ms, p95 815 ms, p99 917 ms;
1,000 executions p50 630 ms, p95 878 ms, p99 1.027 s. Broker RSS 345.6 MiB and
2,007 file descriptors at 1,000 executions.

**Reconnection storm** (`bench -mode storm -n 200 -bytes 262144`), each session
cut once mid-transfer:

```text
attempted=200 disconnected=159 resumed=159 completed=200 failed=0
resume latency (transport cut -> first byte on new conn): p50=5.356ms p95=19.577ms p99=39.938ms max=43.992ms
total wall time: 565ms, resumes/s: 281
```

159 of 200 cuts landed before their session finished; every affected session
resumed and all 200 completed.

**Synthetic endpoints**, no OS subprocesses, 10,000 executions of 4 KiB:

```text
sessions running at once (observed max): 256
endpoints launched: 10000 (expected 10000), stdin verified 40960000 B, stdout 40960000 B, mismatches 0, endpoint failures 0
wall: 1.729s, peak RSS 1522.2 MiB, fds 20007
```

**Logical session registry**, one million records owning no process and no
buffers:

```text
registration: 482ms total, 2074349 records/s
sequential lookup: 228ms, 4380213 lookups/s
concurrent lookup (8 workers): 69ms, 14442449 lookups/s, failures=0
bytes per logical record: 183.6, RSS 385.2 MiB
```

## Reproducing

```sh
go test ./...              # real subprocesses, real sockets
go test -race ./...
go test -shuffle=on -count=3 ./...

./relayexec demo --bytes 104857600 --seed 42

./relayexec bench -mode registry -n 1000000 -buffer 4096
./relayexec bench -mode sessions -n 500 -bytes 524288
./relayexec bench -mode storm   -n 200 -bytes 262144
./relayexec bench -mode synth   -n 10000 -bytes 4096 -maxactive 256
./relayexec bench -mode diag    -n 500 -bytes 524288 -maxactive 64
./relayexec bench -mode direct-mixed -n 500 -bytes 524288 -maxactive 64

# Profiling (separate runs; instrumentation changes scheduling).
./relayexec bench -mode diag -n 500 -bytes 524288 -maxactive 64 -cpuprofile cpu.out
./relayexec bench -mode diag -n 500 -bytes 524288 -maxactive 64 -blockprofile block.out -mutexprofile mutex.out
./relayexec bench -mode trace -n 500 -bytes 524288 -maxactive 64 -traceto trace.out
go tool trace -pprof=sched trace.out > sched.pprof
```

`direct-mixed` is the native baseline: same helper child, same payloads, same
hashing, same admission cap, with no RelayExec in the path. Always compare it
against a RelayExec run with the same `-maxactive`; an uncapped native run is not
an equivalent workload.

Throughput figures count stdin and stdout payload bytes only. They exclude
16-byte frame headers and control frames, and they exclude process creation, so
the marginal rate differs from wall-clock payload rate.

## What the tests prove

| Test | Invariant |
|---|---|
| `TestReconnectMidStreamKeepsExactInput` | cut mid-DATA: one child launch, exact stdin, FIN recorded once |
| `TestLostAckSuppressesDuplicates` | dropped ACK + cut: retransmitted prefix trimmed, no duplicate bytes |
| `TestLostFinAckStillCompletes` | dropped FIN_ACK: execution completes with final input state reported |
| `TestOutputReplayAfterDisconnect` | cut mid-output: stdout/stderr hashes and lengths exact, delivered bytes never replayed |
| `TestBrokerInstanceChangeIsUnknownOutcome` | replaced broker: `unknown_outcome`, never relaunches |
| `TestStaleAttachmentIsFenced` | a replaced connection cannot affect the current generation |
| `TestWindowGrantsClampButRejectImpossibleOffsets` | credit bounds and impossible offsets |
| `TestGraceExpiryAndRetention` | detached session killed after grace, then expires to a tombstone |
| `TestEarlyExitDoesNotHang` | a child that closes stdin without a recorded FIN yields an explicit input failure, not a reconnect loop |
| `TestOutputCursorGapRejected` | resume cursor outside retained output rejected with `retention_gap` |
| `TestReferenceModelUnderDeterministicCuts` | model-based reference state machine under injected cuts |
| `internal/wire`, `internal/replay` fuzz targets | header validation before payload allocation, offset arithmetic, no eviction of unacknowledged bytes |

## Rejected experiment: transport multiplexing

A yamux-style multiplexed transport was implemented and measured: many logical
streams sharing a small pool of physical connections, with a single-owner writer
per lane. It was **slower for the equivalent real-subprocess workload** (8.634 s
per 1,000 executions and roughly 3.1 s per 500, versus dedicated connections at
the same figures on the dedicated path, because one lane writer serialized work
that dedicated connections had performed in parallel) and it deadlocked when 64
real subprocesses shared a single lane. It has been removed rather than shipped.
The protocol is transport-agnostic, so a future multiplexed or SSH transport can
be added behind the same `net.Conn` seam.

## Decisions worth recording

- **Built rather than adapted.** Arcbox is the closest prior art (idempotent
  execution IDs, offset-idempotent stdin, resumable attachments) but is a macOS
  microVM platform with a gRPC API, so it is a conformance reference rather than a
  smaller owner for a Linux box. Codex exec-server retains destination-owned
  sessions in remote mode, so process survival alone is not a differentiator, but
  its stdin path has no offset-ACK retransmission and no independent input FIN.
  Eternal Terminal and ssh-obi are terminal-session systems. None satisfies this
  contract in a form that is less complex for this case. See
  [`docs/PRIOR_ART.md`](docs/PRIOR_ART.md).
- Standard library only; no dependencies.
- Unix socket by default (0700 directory, 0600 socket, stale/live/foreign checks);
  loopback-only TCP for tests and benchmarks.
- Deterministic fault proxy: drops complete frames by kind and occurrence, or cuts
  at an exact forwarded-byte count in either direction.

## Limitations

- **No SSH transport on the default path.** Only Unix socket and loopback TCP were
  exercised for the measured results. `internal/sshtransport` is an experimental
  adapter that is not wired into any supported command, and SSH recovery is not a
  demonstrated capability of this release.
- **Not production ready.** No TLS, no authentication beyond local socket
  permissions and a per-execution secret, no multi-tenant isolation. The child
  runs as the broker user.
- **No PTY**, no terminal resize, no multi-client attach, no durable restart across
  broker restart. Broker or client crash ends transparent recovery and the outcome
  is reported as unknown.
- **Real-subprocess scalability is 6.1–7.2× native** at 500–1,000 executions. The
  remaining cost is per-byte pipeline work. This is unexplained overhead, not a
  hardware or OS limit claim.
- **Memory per concurrent session is high**: 10,000 synthetic endpoints at 4 KiB
  payloads used ~1.5 GiB RSS and 20,007 file descriptors. Buffers are byte caps,
  not measured per-session RSS guarantees.
- **macOS arm64 was measured.** The Unix process-group path exists but was not
  exercised on Linux.
- **Demo runs broker and client in one process.** The separate-process commands
  work, but the headline numbers come from the in-process demo.
- **Mutation testing found coverage gaps.** Breaking stdin offset deduplication,
  FIN-below-accepted rejection, or partial-write accounting does not fail the
  current suite. The deduplication and FIN mutants are near-equivalent, because a
  later guard performs the same trimming, but partial-write accounting under a
  short OS pipe write is genuinely untested.
- The fault proxy adds a copy per direction and uses `net.Pipe`; its timings are
  harness timings, not network emulation. No WAN or roaming tests.

## Layout

```text
cmd/relayexec/        broker, run, demo, benchmark and profiling entry points
internal/wire/        frame codec, validation, typed protocol errors, JSON payloads
internal/replay/      bounded offset-addressed byte log (shared by stdin and output)
internal/session/     process owner, registry, attachment fencing, stream state
internal/client/      input retention, reconnect loop, sink delivery
internal/fault/       deterministic fault-injecting proxy
internal/testproc/    deterministic child used by tests and benchmarks
internal/synthetic/   in-process endpoint for protocol benchmarks without subprocesses
internal/sshtransport experimental OpenSSH adapter, not used by any default path
docs/PRIOR_ART.md     prior-art comparison
RELAYEXEC_ARCHITECTURE.md  design brief and engineering notes
```

## License

No license file is included yet; add one before relying on this code.
