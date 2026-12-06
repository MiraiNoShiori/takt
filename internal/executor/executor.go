package executor

import (
	"context"
	"errors"
	"fmt"

	"github.com/MiraiNoShiori/takt/internal/model"
)

var (
	ErrShellDisabled = errors.New("shell execution is disabled; set TAKT_ENABLE_SHELL=true to enable")
	ErrSSRFBlocked   = errors.New("target address blocked by SSRF protection")
)

// LogFunc receives incremental log chunks emitted while a job executes.
type LogFunc func(stream model.LogStream, content string)

// Result captures the terminal outcome of a single job execution.
type Result struct {
	Status       model.RunStatus
	ExitCode     *int
	ErrorMessage string
}

// Dispatcher routes jobs to the concrete M1 executors (http_probe and shell).
type Dispatcher struct {
	httpProbe *HTTPProbeExecutor
	shell     *ShellExecutor
}

func NewDispatcher(enableShell, allowPrivateHTTP bool, maxOutputBytes int) *Dispatcher {
	return &Dispatcher{
		httpProbe: NewHTTPProbeExecutor(allowPrivateHTTP, maxOutputBytes),
		shell:     NewShellExecutor(enableShell, maxOutputBytes),
	}
}

func (d *Dispatcher) ShellEnabled() bool {
	return d.shell.Enabled()
}

func (d *Dispatcher) ValidateJob(job model.Job) error {
	switch job.Kind {
	case model.JobKindHTTPProbe:
		spec, err := job.DecodeHTTPProbeSpec()
		if err != nil {
			return err
		}
		return d.httpProbe.Validate(spec)
	case model.JobKindShell:
		if !d.shell.Enabled() {
			return ErrShellDisabled
		}
		spec, err := job.DecodeShellSpec()
		if err != nil {
			return err
		}
		return d.shell.Validate(spec)
	default:
		return fmt.Errorf("unsupported job kind: %q", job.Kind)
	}
}

func (d *Dispatcher) Execute(ctx context.Context, job model.Job, emit LogFunc) Result {
	if emit == nil {
		emit = func(model.LogStream, string) {}
	}
	switch job.Kind {
	case model.JobKindHTTPProbe:
		spec, err := job.DecodeHTTPProbeSpec()
		if err != nil {
			return Result{Status: model.RunFailed, ErrorMessage: err.Error()}
		}
		return d.httpProbe.Execute(ctx, spec, emit)
	case model.JobKindShell:
		spec, err := job.DecodeShellSpec()
		if err != nil {
			return Result{Status: model.RunFailed, ErrorMessage: err.Error()}
		}
		return d.shell.Execute(ctx, spec, emit)
	default:
		return Result{Status: model.RunFailed, ErrorMessage: fmt.Sprintf("unsupported job kind: %q", job.Kind)}
	}
}
