package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/transport"
	"github.com/google/uuid"
)

type ClientOptions struct {
	ServerAddr       string
	AgentID          string
	Version          string
	Token            string
	Labels           map[string]string
	Concurrency      int
	Heartbeat        time.Duration
	ReconnectBackoff time.Duration
	Logger           *slog.Logger
}

// Client connects to a Takt server over the zero-dependency TKT1 framed TCP transport,
// executes assigned jobs locally using the guarded executor dispatcher, and streams logs and results back in real time.
type Client struct {
	opts       ClientOptions
	dispatcher *executor.Dispatcher
	logger     *slog.Logger

	mu     sync.Mutex
	active map[string]context.CancelFunc
}

func NewClient(dispatcher *executor.Dispatcher, opts ClientOptions) *Client {
	if opts.Concurrency <= 0 {
		opts.Concurrency = 4
	}
	if opts.Heartbeat <= 0 {
		opts.Heartbeat = 10 * time.Second
	}
	if opts.ReconnectBackoff <= 0 {
		opts.ReconnectBackoff = 2 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Version == "" {
		opts.Version = "dev"
	}
	return &Client{
		opts:       opts,
		dispatcher: dispatcher,
		logger:     opts.Logger,
		active:     make(map[string]context.CancelFunc),
	}
}

// Run maintains a resilient framed TCP stream with automatic exponential reconnect until ctx is canceled.
func (c *Client) Run(ctx context.Context) error {
	backoff := c.opts.ReconnectBackoff
	maxBackoff := 30 * time.Second

	for {
		if ctx.Err() != nil {
			return nil
		}
		err := c.runOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			c.logger.Warn("agent stream disconnected; reconnecting", "server", c.opts.ServerAddr, "backoff", backoff, "err", err)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// RunOnce establishes a single connection session (exported for deterministic tests).
func (c *Client) RunOnce(ctx context.Context) error {
	return c.runOnce(ctx)
}

func (c *Client) runOnce(ctx context.Context) error {
	conn, err := transport.Dial(ctx, c.opts.ServerAddr)
	if err != nil {
		return fmt.Errorf("dial takt server: %w", err)
	}
	defer conn.Close()

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	go func() {
		<-streamCtx.Done()
		_ = conn.Close()
	}()

	hostname, _ := os.Hostname()
	_ = conn.SetReadDeadline(time.Now().Add(transport.DefaultHandshakeTimeout))
	if err := conn.SendJSON(transport.FrameRegister, transport.RegisterRequest{
		AgentID:      c.opts.AgentID,
		Hostname:     hostname,
		Version:      c.opts.Version,
		Token:        c.opts.Token,
		Labels:       c.opts.Labels,
		Concurrency:  int32(c.opts.Concurrency),
		ShellEnabled: c.dispatcher.ShellEnabled(),
	}); err != nil {
		return fmt.Errorf("send register: %w", err)
	}

	ackFrame, err := conn.ReadFrame()
	if err != nil {
		return fmt.Errorf("receive register ack: %w", err)
	}
	if ackFrame.Type != transport.FrameRegisterAck {
		return fmt.Errorf("unexpected handshake response frame: %s", ackFrame.Type)
	}
	var ack transport.RegisterAck
	if err := ackFrame.Decode(&ack); err != nil {
		return fmt.Errorf("decode register ack: %w", err)
	}
	if !ack.Accepted {
		if ack.Message != "" {
			return fmt.Errorf("agent registration rejected: %s", ack.Message)
		}
		return fmt.Errorf("agent registration rejected")
	}
	_ = conn.SetReadDeadline(time.Time{})

	hbInterval := c.opts.Heartbeat
	if ack.HeartbeatIntervalSeconds > 0 {
		serverInterval := time.Duration(ack.HeartbeatIntervalSeconds) * time.Second
		if serverInterval < hbInterval {
			hbInterval = serverInterval
		}
	}

	c.logger.Info("agent registered with takt server",
		"agent_id", c.opts.AgentID,
		"server", c.opts.ServerAddr,
		"server_instance", ack.ServerInstanceID,
		"labels", c.opts.Labels,
		"concurrency", c.opts.Concurrency,
		"shell_enabled", c.dispatcher.ShellEnabled(),
	)

	var activeCount atomic.Int32
	var wg sync.WaitGroup
	hbDone := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbDone:
				return
			case <-streamCtx.Done():
				return
			case <-ticker.C:
				if err := conn.SendJSON(transport.FrameHeartbeat, transport.Heartbeat{
					AgentID:         c.opts.AgentID,
					ActiveRuns:      activeCount.Load(),
					TimestampUnixMs: time.Now().UTC().UnixMilli(),
				}); err != nil {
					cancelStream()
					return
				}
			}
		}
	}()

	var recvErr error
	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && ctx.Err() == nil {
				recvErr = err
			}
			break
		}
		switch frame.Type {
		case transport.FrameAssignRun:
			var assign transport.AssignRun
			if err := frame.Decode(&assign); err != nil {
				continue
			}
			wg.Add(1)
			go func(a transport.AssignRun) {
				defer wg.Done()
				activeCount.Add(1)
				defer activeCount.Add(-1)
				c.executeAssigned(streamCtx, &a, conn)
			}(assign)
		case transport.FrameCancelRun:
			var cancelMsg transport.CancelRun
			if err := frame.Decode(&cancelMsg); err == nil {
				c.cancelAssigned(cancelMsg.RunID)
			}
		case transport.FramePing:
			var p transport.Ping
			_ = frame.Decode(&p)
			_ = conn.SendJSON(transport.FramePong, p)
		}
	}

	close(hbDone)
	cancelStream()
	c.cancelAll()
	wg.Wait()
	return recvErr
}

func (c *Client) executeAssigned(baseCtx context.Context, assign *transport.AssignRun, conn *transport.Conn) {
	timeout := time.Duration(assign.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	c.mu.Lock()
	c.active[assign.RunID] = cancel
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.active, assign.RunID)
		c.mu.Unlock()
	}()

	jobID, _ := uuid.Parse(assign.JobID)
	job := model.Job{
		ID:             jobID,
		Name:           assign.JobName,
		Kind:           model.JobKind(assign.Kind),
		Spec:           assign.SpecJSON,
		TimeoutSeconds: int(assign.TimeoutSeconds),
	}

	emit := func(stream model.LogStream, content string) {
		_ = conn.SendJSON(transport.FrameLogChunk, transport.LogChunk{
			RunID:           assign.RunID,
			Stream:          string(stream),
			Content:         content,
			TimestampUnixMs: time.Now().UTC().UnixMilli(),
		})
	}

	result := c.dispatcher.Execute(runCtx, job, emit)
	resMsg := transport.RunResult{
		RunID:            assign.RunID,
		Status:           string(result.Status),
		ErrorMessage:     result.ErrorMessage,
		FinishedAtUnixMs: time.Now().UTC().UnixMilli(),
	}
	if result.ExitCode != nil {
		resMsg.HasExitCode = true
		resMsg.ExitCode = int32(*result.ExitCode)
	}
	if err := conn.SendJSON(transport.FrameRunResult, resMsg); err != nil {
		c.logger.Warn("send run result failed", "run_id", assign.RunID, "err", err)
	}
}

func (c *Client) cancelAssigned(runID string) {
	c.mu.Lock()
	cancel, ok := c.active[runID]
	c.mu.Unlock()
	if ok {
		cancel()
	}
}

func (c *Client) cancelAll() {
	c.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(c.active))
	for _, fn := range c.active {
		cancels = append(cancels, fn)
	}
	c.mu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}
