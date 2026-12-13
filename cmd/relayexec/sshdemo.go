package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"hash"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"relayexec/internal/client"
	"relayexec/internal/sshtransport"
	"relayexec/internal/testproc"
	"relayexec/internal/wire"
)

func runBridge(args []string) int {
	fs := flag.NewFlagSet("bridge", flag.ContinueOnError)
	socket := fs.String("socket", "", "broker unix socket on this host")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *socket == "" {
		fmt.Fprintln(os.Stderr, "relayexec bridge: --socket is required")
		return 2
	}
	if err := sshtransport.Bridge(*socket, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "relayexec bridge:", err)
		return 1
	}
	return 0
}

type sshOpts struct {
	host, identity, knownHosts, remoteBin, remoteSocket string
	port                                                int
	total, stdoutBytes, stderrBytes, cutAfter           int64
	seed                                                uint64
}

func (o sshOpts) transport() sshtransport.Config {
	return sshtransport.Config{
		Host:         o.host,
		Port:         o.port,
		IdentityFile: o.identity,
		KnownHosts:   o.knownHosts,
		RemoteBinary: o.remoteBin,
		RemoteSocket: o.remoteSocket,
	}
}

// sshRun executes one command on the remote host with host verification on.
func (o sshOpts) sshRun(ctx context.Context, remote string) ([]byte, error) {
	args := []string{
		"-T",
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + o.knownHosts,
		"-o", "GlobalKnownHostsFile=/dev/null",
		"-o", "ConnectTimeout=10",
	}
	if o.port != 0 {
		args = append(args, "-p", strconv.Itoa(o.port))
	}
	if o.identity != "" {
		args = append(args, "-i", o.identity, "-o", "IdentitiesOnly=yes")
	}
	args = append(args, o.host, remote)
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "ssh", args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("ssh %s: %w: %s", remote, err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

func runSSHDemo(args []string) int {
	fs := flag.NewFlagSet("ssh-demo", flag.ContinueOnError)
	host := fs.String("host", "", "ssh destination (alias or user@host)")
	port := fs.Int("port", 0, "ssh port")
	identity := fs.String("identity", "", "private key for ssh")
	knownHosts := fs.String("known-hosts", "", "dedicated known_hosts file with the pinned host key")
	remoteBin := fs.String("remote-binary", "", "relayexec binary path on the remote host")
	remoteSocket := fs.String("remote-socket", "/tmp/relayexec-broker.sock", "broker socket path on the remote host")
	total := fs.Int64("bytes", 64<<20, "stdin bytes for the workloads")
	stdoutBytes := fs.Int64("stdout-bytes", 4<<20, "child stdout bytes")
	stderrBytes := fs.Int64("stderr-bytes", 1<<20, "child stderr bytes")
	seed := fs.Uint64("seed", 42, "deterministic stream seed")
	cutAfter := fs.Int64("cut-after", 4<<20, "disconnect the first connection after this many bytes")
	cutAfter2 := fs.Int64("cut-after-2", 8<<20, "disconnect the second connection after this many bytes")
	baselineCut := fs.Int64("baseline-cut-after", 4<<20, "disconnect ordinary SSH after this many bytes")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *host == "" || *remoteBin == "" || *knownHosts == "" {
		fmt.Fprintln(os.Stderr, "relayexec ssh-demo: --host, --remote-binary and --known-hosts are required")
		return 2
	}
	o := sshOpts{
		host: *host, port: *port, identity: *identity, knownHosts: *knownHosts,
		remoteBin: *remoteBin, remoteSocket: *remoteSocket,
		total: *total, stdoutBytes: *stdoutBytes, stderrBytes: *stderrBytes,
		seed: *seed, cutAfter: *cutAfter,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	fmt.Println("=== environment ===")
	info, err := o.sshRun(ctx, "uname -srm; nproc; echo user=$(id -un)")
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec ssh-demo:", err)
		return 1
	}
	fmt.Printf("remote: %s", string(info))

	// ---- Part A: ordinary SSH piped execution, disconnected mid-transfer ----
	fmt.Println("\n=== A: ordinary SSH pipe (connection is the process lifetime) ===")
	baseCut := *baselineCut
	if baseCut <= 0 || baseCut >= o.total {
		baseCut = o.total / 2
	}
	aReport := "/tmp/relayexec-baseline-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".jsonl"
	aRes, err := runBaseline(ctx, o, o.total, o.seed, baseCut, aReport)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec ssh-demo: baseline:", err)
		return 1
	}
	fmt.Printf("stdin attempted by local writer: %d bytes\n", aRes.written)
	fmt.Printf("stdin accepted by the remote child: %d bytes\n", aRes.childLength)
	fmt.Printf("bytes lost to the disconnection: %d\n", aRes.written-int64(aRes.childLength))
	fmt.Printf("remote child exit after disconnect: %v\n", aRes.exit)
	fmt.Printf("remote child reports EOF at its own end: %v\n", aRes.childSawEOF)

	// ---- Part B: RelayExec over SSH, same workload, real SSH kills ----
	fmt.Println("\n=== B: RelayExec over SSH (broker and child survive the session) ===")
	if err := startRemoteBroker(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, "relayexec ssh-demo:", err)
		return 1
	}
	fmt.Println("remote broker started as a detached daemon")

	producer := testproc.NewHashingReader(o.seed, uint64(o.total))
	outSum := newCountingHash()
	errSum := newCountingHash()
	var dials int32
	var kills int32
	base := sshtransport.Dialer{Config: o.transport()}
	deadlineAt := time.Now().Add(10 * time.Minute)
	dial := func(ctx context.Context) (net.Conn, error) {
		conn, derr := base.Dial(ctx)
		if derr != nil {
			return nil, derr
		}
		n := atomic.AddInt32(&dials, 1)
		limit := int64(0)
		switch n {
		case 1:
			limit = o.cutAfter
		case 2:
			limit = *cutAfter2
		}
		if limit > 0 {
			return &killAfter{Conn: conn, limit: limit, kills: &kills, deadline: deadlineAt}, nil
		}
		return conn, nil
	}

	c, err := client.New(client.Config{
		InputCapacity:     256 << 10,
		OutputCapacity:    64 << 10,
		HandshakeTimeout:  20 * time.Second,
		WriteTimeout:      30 * time.Second,
		KeepAliveInterval: 2 * time.Second,
		IdleTimeout:       60 * time.Second,
		ReconnectDeadline: 3 * time.Minute,
		CancelWait:        5 * time.Second,
		MinBackoff:        20 * time.Millisecond,
		MaxBackoff:        300 * time.Millisecond,
	}, dial)
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayexec ssh-demo:", err)
		return 1
	}

	remoteReport := "/tmp/relayexec-ssh-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".jsonl"
	spec := wire.Spec{
		Argv: []string{o.remoteBin, "testproc", "mixed",
			"--seed", strconv.FormatUint(o.seed, 10),
			"--stdin-length", strconv.FormatInt(o.total, 10),
			"--stdout-bytes", strconv.FormatInt(o.stdoutBytes, 10),
			"--stderr-bytes", strconv.FormatInt(o.stderrBytes, 10),
			"--report", remoteReport,
		},
		Cwd: "/tmp",
	}

	start := time.Now()
	res, runErr := c.Run(ctx, spec, producer, outSum, errSum)
	elapsed := time.Since(start)

	wantIn, _ := testproc.Sum(o.seed, uint64(o.total))
	wantOut, _ := testproc.Sum(o.seed^testproc.StdoutSeed, uint64(o.stdoutBytes))
	wantErr, _ := testproc.Sum(o.seed^testproc.StderrSeed, uint64(o.stderrBytes))

	reportRaw, rerr := o.sshRun(ctx, "cat "+remoteReport)
	reports, perr := parseReports(reportRaw)
	starts, pids := 0, map[int]bool{}
	var done *testproc.Report
	for i := range reports {
		switch reports[i].Event {
		case "start":
			starts++
			pids[reports[i].PID] = true
		case "done":
			done = &reports[i]
		}
	}
	brokerAlive, _ := o.sshRun(ctx, "pgrep -f 'relayexec broker' | head -1")

	fmt.Printf("stdin produced / accepted / written: %d / %d / %d\n",
		res.InputProduced, res.Stdin.Accepted, res.Stdin.Written)
	fmt.Printf("stdin sha256 client / child: %s / %s\n", wantIn, reportHash(done))
	fmt.Printf("stdin verified by child: %v\n", reportOK(done, wantIn, uint64(o.total)))
	fmt.Printf("stdout delivered / expected: %d / %d (hash match: %v)\n",
		res.DeliveredStdout, o.stdoutBytes, outSum.sum() == wantOut)
	fmt.Printf("stderr delivered / expected: %d / %d (hash match: %v)\n",
		res.DeliveredStderr, o.stderrBytes, errSum.sum() == wantErr)
	fmt.Printf("child launches (report start lines): %d, distinct child pids: %d\n", starts, len(pids))
	fmt.Printf("connections / attachments / reconnects: %d / %d / %d\n",
		res.Connections, res.Attachments, res.Reconnects)
	fmt.Printf("ssh processes force-killed mid-transfer: %d\n", atomic.LoadInt32(&kills))
	fmt.Printf("remote broker still alive after session kills: %v\n", len(bytes.TrimSpace(brokerAlive)) > 0)
	fmt.Printf("stdin FIN recorded / pipe closed: %v / %v\n", res.Stdin.FinRecorded, res.Stdin.PipeClosed)
	fmt.Printf("exit: state=%s code=%v signal=%q output_complete=%v\n",
		res.State, codeString(res.Code), res.Signal, res.OutputComplete)
	fmt.Printf("wall time including injected downtime: %v\n", elapsed.Round(time.Millisecond))
	if rerr != nil {
		fmt.Printf("report fetch error: %v\n", rerr)
	}
	if perr != nil {
		fmt.Printf("report parse error: %v\n", perr)
	}
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "relayexec ssh-demo: %v\n", runErr)
		return 1
	}
	ok := starts == 1 && len(pids) == 1 &&
		res.Stdin.Accepted == uint64(o.total) && res.Stdin.Written == uint64(o.total) &&
		reportOK(done, wantIn, uint64(o.total)) &&
		res.DeliveredStdout == uint64(o.stdoutBytes) && outSum.sum() == wantOut &&
		res.DeliveredStderr == uint64(o.stderrBytes) && errSum.sum() == wantErr &&
		res.OutputComplete && res.Reconnects >= 2 &&
		len(bytes.TrimSpace(brokerAlive)) > 0
	if !ok {
		fmt.Println("verdict: FAILED (see mismatched fields above)")
		return 1
	}
	fmt.Println("verdict: one child, exact streams, broker survived multiple real SSH disconnections")
	return 0
}

// killAfter kills the SSH process once it has written limit bytes, which is a
// genuine session teardown rather than a proxy fault.
type killAfter struct {
	net.Conn
	limit    int64
	written  int64
	kills    *int32
	deadline time.Time
}

func (k *killAfter) Write(p []byte) (int, error) {
	n, err := k.Conn.Write(p)
	k.written += int64(n)
	if k.written >= k.limit {
		atomic.AddInt32(k.kills, 1)
		k.limit = 1 << 62 // one kill per connection
		_ = k.Conn.Close()
	}
	return n, err
}

type countingHash struct {
	h      hash.Hash
	length uint64
}

func newCountingHash() *countingHash { return &countingHash{h: sha256.New()} }

func (c *countingHash) Write(p []byte) (int, error) {
	c.length += uint64(len(p))
	return c.h.Write(p)
}

func (c *countingHash) sum() string { return fmt.Sprintf("%x", c.h.Sum(nil)) }

type baselineResult struct {
	written     int64
	childLength uint64
	childSawEOF bool
	exit        string
}

func runBaseline(ctx context.Context, o sshOpts, total int64, seed uint64, cut int64, report string) (baselineResult, error) {
	remote := fmt.Sprintf("%s testproc sink --seed %d --report %s; echo EXIT=$?", o.remoteBin, seed, report)
	args := []string{
		"-T",
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + o.knownHosts,
		"-o", "GlobalKnownHostsFile=/dev/null",
	}
	if o.port != 0 {
		args = append(args, "-p", strconv.Itoa(o.port))
	}
	if o.identity != "" {
		args = append(args, "-i", o.identity, "-o", "IdentitiesOnly=yes")
	}
	args = append(args, o.host, remote)

	cmd := exec.CommandContext(ctx, "ssh", args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return baselineResult{}, err
	}
	var outBuf bytes.Buffer
	cmd.Stdout = &outBuf
	if err := cmd.Start(); err != nil {
		return baselineResult{}, err
	}
	pr := &testproc.Reader{Seed: seed, Remaining: uint64(total)}
	buf := make([]byte, 32<<10)
	var written int64
	for written < cut {
		n := int64(len(buf))
		if n > cut-written {
			n = cut - written
		}
		nr, rerr := pr.Read(buf[:n])
		if nr > 0 {
			w, werr := stdin.Write(buf[:nr])
			written += int64(w)
			if werr != nil {
				break
			}
		}
		if rerr != nil {
			break
		}
	}
	// The disconnect is a real SSH teardown while input is still outstanding.
	_ = cmd.Process.Kill()
	_ = stdin.Close()
	_ = cmd.Wait()

	out, _ := o.sshRun(ctx, "cat "+report)
	reports, _ := parseReports(out)
	res := baselineResult{written: written, exit: strings.TrimSpace(outBuf.String())}
	for _, r := range reports {
		if r.Event == "done" {
			res.childLength = r.Length
			res.childSawEOF = r.Error == ""
		}
	}
	return res, nil
}

func startRemoteBroker(ctx context.Context, o sshOpts) error {
	cmdline := fmt.Sprintf(
		"pkill -f 'relayexec bridge' >/dev/null 2>&1; rm -f %[1]s; "+
			"setsid nohup %[2]s broker --socket %[1]s >/tmp/relayexec-broker.log 2>&1 </dev/null & "+
			"for i in $(seq 1 50); do [ -S %[1]s ] && exit 0; sleep 0.1; done; "+
			"echo 'broker socket did not appear' >&2; tail -5 /tmp/relayexec-broker.log >&2; exit 1",
		o.remoteSocket, o.remoteBin)
	if _, err := o.sshRun(ctx, cmdline); err != nil {
		return fmt.Errorf("start remote broker: %w", err)
	}
	return nil
}

func parseReports(b []byte) ([]testproc.Report, error) {
	var out []testproc.Report
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var r testproc.Report
		if err := json.Unmarshal(line, &r); err != nil {
			return out, err
		}
		out = append(out, r)
	}
	return out, sc.Err()
}

func reportHash(r *testproc.Report) string {
	if r == nil {
		return ""
	}
	return r.SHA256
}

func reportOK(r *testproc.Report, want string, length uint64) bool {
	return r != nil && r.Match && r.Error == "" && r.SHA256 == want && r.Length == length
}
