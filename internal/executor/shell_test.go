package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
)

// TestShellHelperProcess is a helper subprocess invoked by TestShellExecutor_TimeoutKillsChildProcessGroup.
func TestShellHelperProcess(t *testing.T) {
	role := os.Getenv("TAKT_TEST_HELPER_ROLE")
	if role == "" {
		return
	}
	switch role {
	case "child":
		time.Sleep(60 * time.Second)
		os.Exit(0)
	case "parent":
		exe, err := os.Executable()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		child := exec.Command(exe, "-test.run=^TestShellHelperProcess$")
		child.Env = append(os.Environ(), "TAKT_TEST_HELPER_ROLE=child")
		if err := child.Start(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		pidFile := os.Getenv("TAKT_TEST_CHILD_PID_FILE")
		if err := os.WriteFile(pidFile, []byte(strconv.Itoa(child.Process.Pid)), 0o600); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(4)
		}
		fmt.Println("child_ready")
		time.Sleep(60 * time.Second)
		os.Exit(0)
	}
}

func TestShellExecutor_DisabledByDefault(t *testing.T) {
	exec := NewShellExecutor(false, 4096)
	if err := exec.Validate(model.ShellSpec{Command: "echo hi"}); !errors.Is(err, ErrShellDisabled) {
		t.Fatalf("expected ErrShellDisabled from Validate, got %v", err)
	}

	res := exec.Execute(context.Background(), model.ShellSpec{Command: "echo hi"}, func(model.LogStream, string) {})
	if res.Status != model.RunFailed || !strings.Contains(res.ErrorMessage, "disabled") {
		t.Fatalf("expected disabled failure from Execute, got %+v", res)
	}
}

func TestShellExecutor_OutputTruncation(t *testing.T) {
	exec := NewShellExecutor(true, 64)
	var mu sync.Mutex
	var logs []string
	emit := func(stream model.LogStream, content string) {
		mu.Lock()
		logs = append(logs, string(stream)+":"+content)
		mu.Unlock()
	}

	var cmd string
	if runtime.GOOS == "windows" {
		cmd = "echo 0123456789012345678901234567890123456789 & echo 0123456789012345678901234567890123456789"
	} else {
		cmd = "printf '0123456789012345678901234567890123456789\\n0123456789012345678901234567890123456789\\n'"
	}

	res := exec.Execute(context.Background(), model.ShellSpec{Command: cmd}, emit)
	if res.Status != model.RunSucceeded {
		t.Fatalf("expected RunSucceeded, got %+v", res)
	}

	joined := strings.Join(logs, "\n")
	if !strings.Contains(joined, "output truncated") {
		t.Fatalf("expected truncation notice in logs, got %q", joined)
	}
}

func TestShellExecutor_TimeoutKillsChildProcessGroup(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	pidFile := filepath.Join(t.TempDir(), "child.pid")
	var command string
	if runtime.GOOS == "windows" {
		command = fmt.Sprintf(`"%s" -test.run=TestShellHelperProcess`, exe)
	} else {
		command = fmt.Sprintf(`'%s' -test.run='^TestShellHelperProcess$'`, exe)
	}

	shellExec := NewShellExecutor(true, 64*1024)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	childReady := make(chan struct{}, 1)
	doneCh := make(chan Result, 1)
	var logMu sync.Mutex
	var captured []string
	go func() {
		res := shellExec.Execute(ctx, model.ShellSpec{
			Command: command,
			Env: map[string]string{
				"TAKT_TEST_HELPER_ROLE":    "parent",
				"TAKT_TEST_CHILD_PID_FILE": pidFile,
			},
		}, func(stream model.LogStream, content string) {
			logMu.Lock()
			captured = append(captured, string(stream)+":"+content)
			logMu.Unlock()
			if strings.Contains(content, "child_ready") {
				select {
				case childReady <- struct{}{}:
				default:
				}
			}
		})
		doneCh <- res
	}()

	select {
	case <-childReady:
	case res := <-doneCh:
		logMu.Lock()
		out := strings.Join(captured, "\n")
		logMu.Unlock()
		t.Fatalf("command exited before child became ready: %+v\nlogs:\n%s", res, out)
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("timed out waiting for helper parent to spawn child process")
	}

	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read child pid file: %v", err)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil || childPID <= 0 {
		t.Fatalf("invalid child pid %q: %v", string(rawPID), err)
	}
	if !isProcessAlive(childPID) {
		t.Fatalf("expected spawned child process %d to be alive before timeout", childPID)
	}

	res := <-doneCh
	if res.Status != model.RunTimedOut {
		t.Fatalf("expected RunTimedOut, got %+v", res)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !isProcessAlive(childPID) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("descendant child process %d survived after process-group timeout termination", childPID)
}
