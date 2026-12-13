//go:build !unix

package session

import (
	"errors"
	"os"
	"os/exec"
)

func configureProcessGroup(cmd *exec.Cmd) {}

func killProcessGroup(pid int) error {
	return errors.New("relayexec: process-group cancellation is only implemented on Unix")
}

func processStatus(ps *os.ProcessState) (*int, string) {
	if ps == nil {
		return nil, ""
	}
	code := ps.ExitCode()
	if code < 0 {
		return nil, "signal"
	}
	return &code, ""
}
