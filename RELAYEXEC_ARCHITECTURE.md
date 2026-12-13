# RelayExec — architecture and implementation brief

**Target:** Tesser (YC W27) · **Language:** Go · **Status:** design, not implemented · **Scope:** one focused prototype

## 1. Decision and evidence

Build a reconnectable **non-interactive process pipe**, not another SSH client, terminal multiplexer, sandbox platform, or generic workflow engine. The concrete problem is that losing the transport can terminate a process's input before its real producer reaches EOF. The project must demonstrate an actual subprocess receiving a continuous binary stream across transport failures, with separate output streams and honest terminal status.

Tesser already supports remote command output recovery. Its public box reference describes the restriction on in-flight piped input, and its changelog describes reporting interrupted input and returning 255. Do not claim that this is an undisclosed bug, that Tesser has no reconnect support, or that its private code works in any particular way. The integration below is a proposal, not an implementation inside Tesser. No Tesser account, cloud VM, paid API or GPU is necessary for the core prototype.

### Prior art: do not reinvent or misrepresent it

| System | Relevant existing capability | Design consequence |
|---|---|---|
| Eternal Terminal | Reconnection, numbered packets and catch-up buffers; public reader/writer code shows buffering before transmission and explicit failure when replay history is unavailable. | Replay is established prior art. Learn from it; do not market replay itself as novel. Avoid unbounded catch-up materialization and recovery locks spanning blocking I/O. |
| Mosh | Roaming interactive terminal and synchronized terminal state. | Terminal state synchronization is not our binary pipe contract. Do not implement a PTY. |
| ssh-obi | Persistent terminal sessions using SSH as a transport and a separate broker. | SSH-backed reattachment is also prior art. Reuse the concept without reproducing an interactive shell. |
| Arcbox | Documented resumable execution, idempotent start, output cursors and explicit retention gaps. | Stable execution identity and output offsets are not novel. Examine its stdin contract before any comparative claim. |
| Codex exec-server | Process RPCs, pipe stdin, output cursors, endpoint-owned relay retransmission. | Separate reliable transport from process management. Do not imply competing implementations lack recovery. |
| Standard SSH / Docker attach | Remote processes with stdin/stdout/stderr channels. | Transport EOF and application EOF need deliberately distinct lifecycles for our use case. |

The differentiator to demonstrate is a **small, testable process-pipe contract suited to Tesser's documented input interruption case**, with bounded buffers, precise acknowledgements, and deterministic tests around lost ACKs, partial frames and FIN. It is not a claim of global novelty or superior performance to these tools. If an existing dependency already meets all requirements with less complexity, report that and prefer an evaluation/integration or a conformance harness instead of a clone.

Sources reviewed 2026-12-13 (public documentation, selected source files; not exhaustive repository audits):

- https://tesser.sh/docs/reference/boxes
- https://tesser.sh/docs/changelog
- https://tesser.sh/docs/config
- https://tesser.sh/docs/where-your-code-goes
- https://tesser.sh/docs/cli-reference
- https://github.com/MisterTea/EternalTerminal/blob/master/docs/protocol.md
- https://github.com/MisterTea/EternalTerminal/blob/master/src/base/BackedWriter.cpp
- https://github.com/MisterTea/EternalTerminal/blob/master/src/base/BackedReader.cpp
- https://github.com/MisterTea/EternalTerminal/releases
- https://mosh.org/
- https://github.com/menhera-org/ssh-obi
- https://github.com/arcboxlabs/arcbox/blob/master/docs/sandbox-api.md (public indexed excerpt; raw file could not be fetched)
- https://github.com/openai/codex/blob/main/codex-rs/exec-server/README.md

## 2. Scope and guarantees

### Required

- Real `exec.Cmd` child with three independent binary pipes, no pseudo-terminal.
- Child lifetime owned by a broker that survives attachment transport failure.
- Single live client attachment per execution. Reconnect automatically in the same client process.
- Retransmit unacknowledged stdin; suppress duplicates before they enter the input queue.
- Replay stdout and stderr independently from acknowledged byte offsets.
- Explicit, idempotent input FIN, independent from socket EOF.
- Idempotent START, including lost START response; never automatically launch a second child for the same logical request.
- Bounded buffering, flow control, cancellation, timeout and resource cleanup.
- A deterministic fault proxy and real end-to-end subprocess tests.

### Failure model

The client, broker and child remain alive during recoverable transport failures. The network can disconnect after any byte, delay frames, or lose a complete frame or its response at a connection boundary. TCP preserves byte order within one connection; no need to implement UDP reliability. The authenticated peer obeys the protocol, but malformed input must be safely rejected. Broker crash, VM loss, client crash, malicious peer, child crash and arbitrary external side effects are outside transparent recovery. Explicitly signal unknown outcome when the owner disappears. No distributed durability or exactly-once application effects.

Use these terms precisely:

- `accepted`: bytes retained by the receiving broker (in memory) and owned for delivery, not necessarily written into the child pipe.
- `written`: bytes successfully written to the OS stdin pipe, not proof the application consumed them.
- `delivered`: output successfully written to the client's sink, not proof a downstream application durably committed it.
- `completed`: child exited, both output pipes drained, final lengths observed and output delivered to those lengths. Input termination/truncation is also reported independently.

An arbitrary command can exit without reading all input; report that truthfully. Never infer that its exit code proves complete input consumption. A partial input write followed by broker crash is ambiguous: do not rerun. Exactly-once bytes into a live pipe under transport-only failure are the testable goal, not exactly-once effects across crashes.

### Non-goals

PTYs, resize, terminal rendering, multi-writer/multi-reader sessions, durable client restart, persistent broker recovery, VM migration, process checkpointing, authentication infrastructure, TLS implementation, distributed scheduling, Kubernetes, gRPC, io_uring, compression, arbitrary shell interpolation, web UI. No third-party package unless an essential reason is documented.

## 3. Architecture

```text
  local producer                       remote box / local test host
       |                                       |
  client input pump                     execution owner (broker)
       |                                       |
  bounded retained stdin  === transport === bounded input queue
  client output sinks     === reconnect === stdin writer --> child stdin
       ^                                       |
       |                                 child stdout / stderr
       +========= independent replay logs <----+

  The transport may disappear. Both endpoints and the child stay alive.
```

One Go binary, with `broker`, `run`, `bridge` (optional SSH adapter), `demo`, and hidden test-helper subcommands. Use a Unix-domain socket under a user-owned 0700 directory; socket 0600; reject unsafe directories, existing unrelated sockets and symlink paths. For tests, use loopback-only TCP or `net.Pipe`; never listen on a public interface. A local authenticated OS user is the trust boundary. The optional SSH adapter runs a fixed remote bridge that connects to an already-running broker and pumps bytes in both directions. SSH provides authentication/host verification; no second public port or bespoke encryption. Do not auto-install anything on remote hosts. The prototype is not multi-tenant, sandboxed, or suitable for exposing arbitrary execution on a network.

Broker lifetime must be independent of the bridge or SSH process. Start it explicitly for the MVP; no systemd/launchd integration. If SSH integration is attempted, test that the SSH child/bridge dies and the broker + managed command do not. An SSH bridge must not print logs onto protocol stdout; stderr is reserved for bridge diagnostics, not the managed child's stderr (which is framed).

### Modules (small APIs, substantial internals)

```text
cmd/relayexec/         CLI wiring, exit status, demo entry point
internal/wire/        frame codec, validation, typed protocol errors
internal/replay/      bounded byte log with offsets; reusable for input/output
internal/session/     process owner, registry, attachment fencing, stream state
internal/client/      input retention, reconnect loop, sink delivery
internal/fault/       test-only transport fault wrapper / proxy
internal/testproc/    real deterministic child helpers (or test binary helper)
```

Do not create interfaces for every module. Only introduce a transport dial seam and controllable clock where tests require them. `session` owns all process/stream lifecycle state. `wire` knows nothing about `exec.Cmd`. `replay` knows nothing about sessions or the network. A single clear client API can be `Run(ctx, Spec, stdin, stdout, stderr) (Result, error)` with a dial function supplied at construction; the CLI need not expose every internal option. Define cancellability of I/O: generic arbitrary blocking `io.Reader/Writer` cannot always be interrupted; use owned closeable endpoints for the CLI/tests where necessary, and document API limitations rather than claiming no goroutine leaks for uninterruptible user I/O.

## 4. Protocol v1

Length-prefixed binary frames over a reliable byte stream. A simple fixed 16-byte header: version u8, kind u8, stream u8, flags u8 (must be zero for v1), payload length u32 big endian, offset u64 big endian. Use `io.ReadFull` for the header/body, explicit full-write helper, reject short or zero-progress writes. Validate kind/stream/length before allocating; cap DATA payload at 32 KiB, control payload at 16 KiB. Offsets must not overflow u64. Discard an incomplete frame on disconnect. Never apply partial frame effects. Do not reuse a decoder's scratch bytes after returning them to another goroutine.

Each attachment starts with HELLO/START or RESUME; no process-affecting frame before a valid handshake. Control metadata may use strict JSON in bounded frames (reject trailing data, unknown fields, malformed/oversized IDs); DATA is raw bytes, not base64. One transport carries one execution, three streams. Stream IDs: 0 control, 1 stdin, 2 stdout, 3 stderr. No need for multiplexing multiple executions on one connection.

| Frame | Direction | Meaning |
|---|---|---|
| START | C→B | Client-generated 128-bit execution ID + random resume secret; immutable argv/cwd and broker instance expected when known. |
| RESUME | C→B | Existing ID + secret + known instance ID if previously learned + stdout/stderr delivered cursors. No command launch. |
| READY | B→C | Instance ID, execution ID, generation, stdin accepted offset, stdin written offset, stdin FIN status, output base/end offsets and terminal state. |
| DATA | both | Stream and starting byte offset, contiguous payload. Only stdin C→B; stdout/stderr B→C. |
| ACK | both | Next accepted/delivered offset for appropriate stream. Cumulative, monotonic, bounded by actual produced/sent range. |
| WINDOW | both | Absolute maximum authorized end offset; monotonic during attachment, computed from available bounded capacity. |
| FIN | C→B | Final stdin length, not a disconnect signal. |
| FIN_ACK | B→C | Final length plus state: recorded or pipe closed; repeatable. |
| EXIT | B→C | Child exit code or signal, final stdout/stderr lengths, input accepted/written, input terminal state and reason. |
| CANCEL | C→B | Idempotent terminal cancellation request, optionally acknowledge status. |
| ERROR | both | Typed reason, retryable only where explicitly defined. |

No custom cryptography or checksums on every DATA frame: local Unix socket and SSH provide reliable transport/integrity in scope. Use SHA-256 in tests to verify whole streams. Session secrets generated with `crypto/rand`, never logged, compare in constant time; IDs and secret are independent. Validate START arguments and maximum lengths; no `sh -c` constructed from untrusted text. Run argv directly. Explicit shell commands only if the caller supplies a shell as argv.

### Idempotent start and broker loss

Registry reserves ID atomically before spawning. START with same ID, secret and exact spec must attach to existing state (including starting/failed/exited). Conflicting spec or secret must reject. Store a start-spec digest or immutable equality comparison. Start failure is retained as terminal state, not retried silently. The client may retry START only against the same known broker instance, or under the narrowly documented initial handshake ambiguity rule below.

To avoid unknowingly starting twice after broker restart, establish a read-only broker identity handshake before first START; record broker's random instance ID in the client. Every subsequent START/RESUME includes that ID. New broker instance -> UNKNOWN_OUTCOME and no automatic START. If initial identity handshake fails, no START was sent and retry is safe. A new transport's broker identity must match before any command can be spawned. Keep bounded tombstones for evicted executions for the documented retry horizon; prefer refusing new starts when retention capacity is exhausted over evicting live executions or silently allowing ID reuse. Client never retries START after its deadline. No guarantee after tombstone expiry or intentional new IDs.

### Attachment fencing

Maintain monotonically increasing generation in the execution owner. One active attachment. Reserve a new generation under owner lock, stop old attachment, and ensure stale queued requests cannot modify session state (generation check at mutation linearization point). No network or child I/O while holding owner lock. A stdin write already accepted into the session queue belongs to the session, not to the attachment; it may finish after handover. Reconnect must not create another stdin writer. Close stale transport to unblock read/write. Avoid waiting for old connection goroutines while holding state locks. READY describes one coherent state snapshot. Reject stale controls; client discards frames on old attachment. One writer serializes all frames per connection; concurrent writes cannot interleave headers.

## 5. Stream semantics and flow control

Use fixed-capacity ring buffers or bounded chunks, not `append` to an ever-growing byte slice. Each log tracks absolute `base` and `end`; `0 <= base <= end`, `end-base <= cap`. APIs should expose append, range read, acknowledge/drop-prefix, and bounds. Avoid copying all retained data on reconnect; stream bounded chunks as credit permits. Never silently evict unacknowledged bytes.

### Stdin

Client reads at most its remaining retention capacity; retains until broker ACK. It sends only up to advertised absolute credit. Broker accepts a DATA frame only when it is contiguous and within capacity/credit. Duplicate full frame ending at or below accepted offset: ignore and ACK current accepted offset. Partial overlap: trim already accepted prefix, validate and enqueue only the contiguous suffix (under trusted client model). Gap or offset overflow: protocol error. Duplicate differing content after historical bytes were reclaimed is not detectable without extra history; explicitly not a Byzantine protocol. Accept and advance offset atomically with enqueue. Separate one writer goroutine owns child stdin, handles partial writes, advances written cursor by actual n, and releases capacity. No blocking pipe write under state lock. Do not treat a pipe write error as zero bytes if n > 0; report terminal input failure and retained counts.

Credit is `written + inputCapacity` (account for queued/in-flight bytes, and never accept past FIN); ACK is `accepted`. These are deliberately different quantities. The client replays from the broker's accepted offset after reconnect. If that offset is outside client's retained range or produced range, fail loudly. No retry should duplicate bytes into child stdin. An ordinary TCP ACK is not the application ACK.

When producer reaches EOF, send FIN at exact produced length; retain FIN intent until broker acknowledges. Broker records only a FIN equal to current accepted offset (client sends it after all input DATA, resend after reconnect if not recorded). Repeat same FIN is harmless. Conflicting FIN, DATA beyond FIN or new input after close is rejected. Already accepted duplicate DATA can be ACKed. Pipe closes once and only once when written reaches FIN. Transport EOF never closes stdin. If producer returns n>0 with EOF, enqueue n first. If producer returns a non-EOF error, cancel/fail explicitly rather than inventing a successful FIN.

### Stdout and stderr

Separate bounded logs and independent offsets. Child pipe readers append only when space exists; if a log fills, pause that pipe reader, naturally backpressuring the child. No data loss on overflow: output stalls until the consumer resumes, or explicit timeout/cancel ends execution. The output producer must reserve bounded space before reading (include scratch space in memory budget). On attach, resume at client's delivered cursors, reject ahead of end or behind retained base. Writer sends small chunks fairly across both output streams, prioritizes control/ACK/WINDOW frames, never assembles a huge catch-up frame. Client writes in order to its sink and ACKs only bytes actually written. It maintains per-stream delivered cursor across reconnect. On partial sink write, advance by n; fatal sink error -> report/cancel (no pretending success). Client output readers must not block the control decoder indefinitely: bounded separate sink queues; advertise output credit based on delivered+capacity. Reconnect either keep queued bytes with explicit received cursors, or discard uncommitted queued bytes only after stopping/draining old sink worker and taking a coherent delivered cursor. Choose the simpler latter design; document blocking sink constraints. Never replay bytes already written to sink. Cross-stream total ordering is not promised.

### Avoid full-duplex deadlock

Independent transport reader and writer, one stdin pipe writer, one reader per child output, and separate client sink workers. ACKs/FIN/EXIT/CANCEL must not wait behind a full data queue. Coalesce ACK and WINDOW updates as latest values; control slots bounded and reserved. Fair writer selection across streams, no locks held over network writes, read/write deadlines. Receive-side control handling must remain possible at maximum data credit; a valid sender cannot exceed receiver capacity. Avoid sending unlimited control messages; enforce handshake and idle deadlines. Exercise simultaneous full input/output with slow consumers and disconnect during catch-up. The child itself may legitimately block if its consumer refuses to read; report this as backpressure, not data loss.

## 6. Lifecycle and cleanup

```text
Reserved -> Starting -> Running -> Exited/Failed/Cancelled
                             |           |
                      Attached/Detached  Output draining -> Retained -> Expired
```

Attachment status is orthogonal to process state. Detach starts a reconnect grace timer (default 120s; shorter in tests); cancel timer on reattach using generation/epoch check so an old timer cannot kill a new attachment. A separate execution deadline and output-drain deadline prevent stuck descendants or unresponsive sinks. Expiry kills/reaps managed process group (Unix, own process group; best effort for escaped descendants), closes owned descriptors, releases buffers. Preserve terminal reason and output retention within quotas. Do not claim process isolation; commands run as broker user. Retain exit record until output is fully acknowledged or terminal retention TTL expires. On expired state, return explicit unavailable/unknown, never launch replacement.

Use `os.Pipe` with explicit descriptor ownership or carefully coordinate `exec.Cmd` pipe methods; read Go `os/exec` docs. Close parent copies of child-side FDs immediately after start; ensure `Wait` called exactly once. Do not call `Wait` in a manner that closes `StdoutPipe` before all output is read. Distinguish child exited from both streams drained (descendants can hold FDs open). Cancellation closes relevant descriptors to unblock owned goroutines; terminate group and reap; drain with deadline. No child tied to attachment request context. Handle failure at every intermediate allocation/start stage.

Defaults to begin with (measure rather than promise): input retention 256 KiB on each endpoint; stdout and stderr 256 KiB each at broker and client; max frame 32 KiB; max live sessions 32; explicit aggregate buffer budget e.g. 64 MiB and max retained terminal records 1024. Include scratch, in-flight frames and metadata in budget/accounting; lazy allocate where useful. Bound sessions, incomplete handshakes, argv sizes and retention. Do not claim exact RSS cap from buffer arithmetic. Configurable small capacities for adversarial tests. Reconnect backoff with jitter (e.g. 25–1000ms) under deadline; deterministic injected clock/backoff in tests.

## 7. CLI and integration

Proposed interface (implement exact documented commands):

```sh
relayexec broker --socket "$HOME/.relayexec/broker.sock"
relayexec run --socket "$HOME/.relayexec/broker.sock" -- sha256sum < fixture.bin
relayexec demo --bytes 104857600 --seed 42
```

`run` writes only child stdout to stdout and child stderr to stderr. Diagnostic messages go to stderr with a clear prefix or a separate diagnostic file if strict stderr equivalence is required; benchmark/test mode separate diagnostics. Exit status maps to child code after output drained and input state is reported. Distinct protocol/unknown outcome status documented (e.g. 255, with structured reason; child 255 remains distinguishable in JSON result). On interrupt request CANCEL if reachable, otherwise report cancellation unconfirmed and broker grace handles cleanup. Never treat socket close as success.

Optional SSH adapter after core correctness: local client dials by launching `ssh -T -o BatchMode=yes host relayexec bridge` with fixed arguments and verified host key, connecting to a prestarted remote broker. Reconnect creates a new SSH process, not a new managed command. Do not weaken host key checks or accept arbitrary shell fragments from network. Test using an authorized local/owned host only. If no sshd is available, state clearly that only local transport was tested, and do not claim integration with Tesser. Future integration concept: Tesser's existing execution wrapper owns a broker per box; client reconnects through existing SSH transport. This is unverified and must be described as such.

## 8. Correctness tests (first, not last)

Pure replay/codec tests and real subprocess integration tests. Fault injection deterministic by frame type, stream, byte boundary and occurrence; test proxy must close both sides of the old connection. Record seed and injection trace. Use deadlines for tests, not sleeps as assertions. Test explicit observable barriers. Use test child that verifies ordered numbered binary records, outputs a distinct stderr sequence, reports input length/hash and counts invocations. Compare bytes or SHA-256 plus length against independent expected data. Keep a child side-effect/start marker to catch accidental restarts.

| Fault | Required result |
|---|---|
| Lost START response | Same child, one launch. |
| Broker instance changes | Unknown outcome, no implicit new child. |
| Disconnect mid-header or mid-DATA | Partial frame never applied; exact replay. |
| Broker accepts DATA then ACK lost | Duplicate suppressed; child sees one copy. |
| Partial child pipe write | Written advances by n, no duplicated prefix. |
| FIN or FIN_ACK lost | Exactly one stdin close at true final length. |
| Drop immediately before EOF | Child stays alive waiting for remaining bytes. |
| Output sink writes then ACK lost | Resume from delivered cursor; no duplicate output. |
| Both streams full + input full | Bounded buffers, eventual progress when sink resumes; controls still work. |
| Stale attachment sends FIN/DATA/CANCEL | Rejected; current session unaffected. |
| Output produced while disconnected | Retained or backpressured, never silently dropped. |
| Output cursor outside retained range | Explicit error. |
| Child exits early/nonzero | Exact status and input-incomplete state, no hang. |
| Broker/child crash | Explicit failure/unknown; no replay into a new child. |
| Malformed lengths, offsets, IDs, kinds | Reject before allocation or mutation. |
| Client abandons / grace expiry | Process reaped, resources reclaimed. |
| Slow or nonreading input/output | Backpressure and bounded memory; timeout/cancel works. |

Add model-based test with a tiny pure reference byte-stream state machine; generate deterministic action sequences and assert invariants. Test frame parser fuzzing, replay buffer fuzzing (wraparound, tiny capacities), concurrent attach race, repeated reconnect and cancellation. Run `go test ./...`, `go test -race ./...`, `go vet ./...`, `gofmt -l .`. Mutation checks: close stdin on disconnect, ACK before append, skip dedup, advance delivered before sink write, allow stale generation, drop unacked bytes. Each should fail a targeted test. Revert mutations and rerun.

## 9. Benchmark and demonstration

Primary proof is correctness under fault, not a synthetic high-throughput number. Demo must run real child process and real TCP/Unix transport, and deliberately cut it; no fake output. Use deterministic pseudorandom binary fixture generated incrementally (do not load 100 MiB in memory and then claim bounded process memory). Child streaming verifier and independent client sink verifier; use separate hashes/lengths for both output streams. Record same child identity and invocation count across reconnects. Inject at least a mid-frame, post-accept/pre-ACK and lost FIN_ACK fault; show actual reattachment and replay byte counts. Include output emitted during outage and a slow sink. A baseline ordinary SSH pipe is optional if an owned local sshd is available; otherwise compare to an explicitly labeled naive connection-bound pipe using same local transport, not to Tesser itself. Never advertise an improvement over Tesser from this baseline.

Benchmark on same machine and compiled binary; record OS, CPU, Go version, capacities, transport, fault schedule, iterations, payload size and concurrency. Separate clean transfer, reconnect handshake latency, recovery-to-first-new-byte latency, sustained throughput, peak RSS (measure broker and client separately), Go allocations, max buffered bytes, child start count, lost/duplicate bytes, exit state. For concurrent runs use 1, 8, 32 sessions within budgets. Report medians and p95 when enough samples exist; no claims based on one run. Compare clean path to a plain local pipe/socket baseline with same child and payload. Measure under no faults and repeated faults, with a slow consumer. Do not count injected downtime as protocol latency; report total wall time including downtime separately. Targets only: zero duplicate/lost bytes for transport-only recoverable faults, one launch, bounded buffer accounting, no race failures; throughput/reconnect target established after baseline, no arbitrary 10x claim. If profiling shows bottleneck, optimize one measured hotspot only after correctness.

Example output format (illustrative labels only; actual values measured):

```text
transport: local TCP, fault seed: 42
child starts: <actual>
stdin produced / accepted / written: <actual>
connections interrupted / reattached: <actual>
stdin and output hashes match: <actual>
stdout/stderr delivered lengths: <actual>
FIN observed by child: <actual>
maximum retained input/output: <actual>
recovery p50/p95: <actual>
wall throughput: <actual>
exit: <actual>
```

## 10. Implementation order and stop conditions

1. **Validation gate:** reread public Tesser docs; check Eternal Terminal and Arcbox/other alternatives for non-PTY binary input ACK/FIN behavior. If an existing project satisfies the exact need, document it and pivot to a fault/conformance harness or adapter. No unjustified reimplementation. No paid resources.
2. **Codec + ring + pure reference tests:** prove frame limits and cursor semantics.
3. **Broker + normal process:** start once, three streams, exact status, cleanup, no reconnect yet. Add EOF and early-exit tests.
4. **Reconnect correctness:** retained input, output replay, explicit FIN, generation fencing and instance identity. Lost ACK/START tests immediately.
5. **Bounded flow and cancellation:** slow sink, simultaneous streams, deadlines, cleanup. Run race tests.
6. **Fault demo + baseline measurements:** 100 MiB real process, reproducible seed. Only then consider optional SSH bridge and measured optimization.
7. **Review and release preparation:** README with actual problem, contract, quick start, measured results and limitations. Do not claim Tesser integration or remote hiring. No commit/push until user review.

If time is limited, ship the validated local prototype with small scope. Do not add persistent disk state, PTY, multi-client support or elaborate infrastructure to chase a demo. If any core invariant fails, stop feature work and report the failure. A narrow correct system is better than a broad unreliable one.

## 11. Agent handoff and acceptance report

Use this spec as the source of truth. Read any available codebase-design and architecture-review skills before writing code. Prefer existing standard library facilities, small interfaces and deep modules. Review actual source, do not blindly implement the diagram. Record deviations and reasons. No changes to MapGuard/VGit or existing outreach. Create a separate project directory. Do not send emails, publish social posts, or push a repository until approved.

Return: architecture and exact guarantees; source references and alternative evaluation; files changed; commands to reproduce; test and race results; fault traces with real hashes/start count; benchmark table and machine details; memory accounting; limitations (including whether real SSH was tested); actual demo output; any failed or abandoned experiments. Label all unmeasured targets as targets. Do not claim passing tests you did not run.
