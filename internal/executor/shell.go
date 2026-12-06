package executor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/MiraiNoShiori/takt/internal/model"
)

type ShellExecutor struct {
	enabled        bool
	maxOutputBytes int
}

func NewShellExecutor(enabled bool, maxOutputBytes int) *ShellExecutor {
	if maxOutputBytes <= 0 {
		maxOutputBytes = 1 << 20
	}
	return &ShellExecutor{
		enabled:        enabled,
		maxOutputBytes: maxOutputBytes,
	}
}

func (e *ShellExecutor) Enabled() bool {
	return e.enabled
}

func (e *ShellExecutor) Validate(spec model.ShellSpec) error {
	if !e.enabled {
		return ErrShellDisabled
	}
	if strings.TrimSpace(spec.Command) == "" {
		return fmt.Errorf("shell command must not be empty")
	}
	return nil
}

func (e *ShellExecutor) Execute(ctx context.Context, spec model.ShellSpec, emit LogFunc) Result {
	if err := e.Validate(spec); err != nil {
		emit(model.LogSystem, err.Error())
		return Result{Status: model.RunFailed, ErrorMessage: err.Error()}
	}

	cmd := buildShellCommand(spec.Command)
	if spec.WorkDir != "" {
		cmd.Dir = spec.WorkDir
	}
	if len(spec.Env) > 0 {
		env := append([]string(nil), os.Environ()...)
		for k, v := range spec.Env {
			env = append(env, k+"="+v)
		}
		cmd.Env = env
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return Result{Status: model.RunFailed, ErrorMessage: fmt.Sprintf("stdout pipe: %v", err)}
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return Result{Status: model.RunFailed, ErrorMessage: fmt.Sprintf("stderr pipe: %v", err)}
	}

	group, err := startProcessGroup(cmd)
	if err != nil {
		return Result{Status: model.RunFailed, ErrorMessage: fmt.Sprintf("start command: %v", err)}
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = group.Kill()
		case <-done:
		}
	}()

	var totalBytes atomic.Int64
	var truncated atomic.Bool
	var wg sync.WaitGroup
	readPipe := func(stream model.LogStream, r io.Reader) {
		defer wg.Done()
		scanner := bufio.NewScanner(r)
		scanner.Buffer(make([]byte, 4096), 64*1024)
		for scanner.Scan() {
			line := scanner.Text()
			nextTotal := totalBytes.Add(int64(len(line) + 1))
			if nextTotal <= int64(e.maxOutputBytes) {
				emit(stream, line)
			} else if truncated.CompareAndSwap(false, true) {
				emit(model.LogSystem, fmt.Sprintf("output truncated after %d bytes", e.maxOutputBytes))
			}
		}
	}

	wg.Add(2)
	go readPipe(model.LogStdout, stdout)
	go readPipe(model.LogStderr, stderr)

	wg.Wait()
	waitErr := cmd.Wait()
	close(done)
	// Always clean up any stray descendant processes even after the parent exits.
	_ = group.Close()

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		emit(model.LogSystem, "command timed out; terminated process group")
		return Result{Status: model.RunTimedOut, ErrorMessage: "command timed out"}
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		emit(model.LogSystem, "command canceled; terminated process group")
		return Result{Status: model.RunCanceled, ErrorMessage: "command canceled"}
	}

	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			code := exitErr.ExitCode()
			return Result{
				Status:       model.RunFailed,
				ExitCode:     &code,
				ErrorMessage: fmt.Sprintf("command exited with code %d", code),
			}
		}
		return Result{Status: model.RunFailed, ErrorMessage: waitErr.Error()}
	}

	zero := 0
	return Result{Status: model.RunSucceeded, ExitCode: &zero}
}
