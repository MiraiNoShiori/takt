//go:build unix

package executor

import (
	"errors"
	"os/exec"
	"sync"
	"syscall"
)

type processGroup struct {
	pid  int
	once sync.Once
}

func buildShellCommand(command string) *exec.Cmd {
	return exec.Command("/bin/sh", "-c", command)
}

func startProcessGroup(cmd *exec.Cmd) (*processGroup, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true

	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &processGroup{pid: cmd.Process.Pid}, nil
}

// Kill sends SIGKILL to the entire process group (-pgid) so descendant processes cannot survive as orphans.
func (g *processGroup) Kill() error {
	var killErr error
	g.once.Do(func() {
		if g.pid <= 0 {
			return
		}
		if err := syscall.Kill(-g.pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			killErr = err
		}
	})
	return killErr
}

// Close ensures no backgrounded descendant remains alive after the leader exits.
func (g *processGroup) Close() error {
	return g.Kill()
}
