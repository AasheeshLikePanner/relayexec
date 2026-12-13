# Validation gate: prior art and scope decision

Reviewed 2026-12-13. Public documentation and selected source files only; not a
full audit of any repository.

## Problem statement (public Tesser evidence)

Tesser's changelog for v1.1.0 (2026-12-01) says:

> When a dropped ssh connection cuts the piped input of a `tesser exec` or
> `tesser ssh` command, the CLI streams the rest of the output, says the input
> was cut, and exits 255.

That is the documented behavior RelayExec targets. Tesser's public docs also
describe output recovery and a 255 exit for interrupted input. This project does
not claim Tesser's behavior is a bug, does not claim Tesser lacks reconnect
support, and does not claim any knowledge of Tesser's private implementation.
The integration described in `RELAYEXEC_ARCHITECTURE.md` is a proposal.

## Alternatives examined

| Project | What it actually provides | Why it is not the same thing |
|---|---|---|
| Eternal Terminal | Reconnectable **terminal** sessions. Numbered packets, catch-up buffers, sequence headers, and explicit "client is too far behind" failure. `BackedWriter` buffers encrypted packets before transmission and `BackedReader` rejects invalid lengths before allocation. | Interactive PTY/terminal-state transport. Input is terminal keystrokes, not an offset-addressed binary pipe with an application-level stdin ACK and a FIN independent of socket EOF. Its replay design is prior art, not a drop-in process-pipe contract. |
| Mosh | Roaming interactive terminal with synchronized screen state. | Terminal state sync, not binary stdin/stdout/stderr pipes. No PTY in RelayExec by design. |
| ssh-obi | Persistent terminal sessions over SSH using a broker. | Reattachment of an interactive shell is prior art; it does not expose a binary pipe with explicit stdin offsets, ACK, and FIN semantics. |
| Arcbox | **Closest match.** Executions are addressable and resumable. `StartExecution` is idempotent with a caller-supplied execution id. `WriteStdin{offset,data,eof}` deduplicates bytes below the accepted count and rejects offsets past it; `GetStdinStatus` resyncs. Output is offset-addressed, reconnects resume at last offsets, and a retention gap is explicit. Multiple attaches are allowed; process identity and offsets outlive a connection. | It is a macOS sandbox platform (VZ/Firecracker microVMs) with a gRPC API over a local Unix socket. It is not a small Linux/SSH-deployable process owner, has no Tesser transport integration, and carries a whole sandbox/VM lifecycle. It is an excellent **conformance reference** and possible future adapter target, but replacing this prototype with it would add operational scope rather than reduce it for Tesser's Linux boxes. |
| Codex exec-server | JSON-RPC process management. Non-PTY processes keep stdin writable via `process/write` only when started with `pipeStdin`; output is sequence-addressed. Remote mode retains destination-owned sessions, and its README says the harness reconnect flow can resume a retained destination session, bounded by the destination's process/output retention. | Still not the binary-pipe contract: stdin writes carry no caller-supplied offset, no ACK-driven retransmission and no input FIN independent of the process lifecycle, output recovery is bounded by the destination's own retention, and the local transport is stdio/PTY-oriented. |
| Standard SSH / Docker attach | Remote process with three byte channels. | Transport EOF and application stdin EOF share a lifecycle. A dropped transport terminates or truncates the input path. |

## Decision

No examined implementation satisfies **all** of the following in a form that is
less complex to deploy for Tesser's documented case:

1. Linux/Unix process owner independent of the client transport.
2. Three independent raw pipes, no PTY.
3. Offset-addressed stdin retention with ACK-based retransmission and duplicate
   suppression before the child pipe.
4. Explicit stdin FIN independent of socket EOF.
5. Offset-addressed stdout/stderr replay with bounded retention and explicit
   gaps.
6. Idempotent START plus broker-instance identity to avoid double launch.
7. Deterministic transport-fault injection and real subprocess verification.

Arcbox satisfies much of 1-5 inside its own sandbox, but its deployment model is
a macOS microVM platform, and it does not provide Tesser's SSH/transport seam.
Codex exec-server retains destination sessions in remote mode, so process
survival alone is not a differentiator there; what it lacks is offset-idempotent
stdin with ACK-driven retransmission and an input FIN independent of the process
lifecycle. Eternal Terminal and ssh-obi are terminal-session systems, not binary
process pipes.

Therefore build the narrow RelayExec prototype in Go, and keep Arcbox as a
documented conformance reference. A future adapter to Arcbox's execution API is
reasonable only if Tesser targets macOS sandbox hosts; it is not a smaller answer
for Linux boxes or an SSH-owned remote process.
