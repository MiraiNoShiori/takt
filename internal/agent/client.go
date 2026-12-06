package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/model"
	agentv1 "github.com/MiraiNoShiori/takt/proto/agent/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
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

// Client connects to a Takt server over gRPC bidirectional streaming, executes assigned jobs
// locally using the guarded executor dispatcher, and streams logs and results back in real time.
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

// Run maintains a resilient gRPC stream with automatic exponential reconnect until ctx is canceled.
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
	conn, err := grpc.NewClient(
		c.opts.ServerAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                15 * time.Second,
			Timeout:             8 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return fmt.Errorf("dial takt server: %w", err)
	}
	defer conn.Close()

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()
	if c.opts.Token != "" {
		streamCtx = metadata.AppendToOutgoingContext(streamCtx, "authorization", "Bearer "+c.opts.Token)
	}

	client := agentv1.NewAgentServiceClient(conn)
	stream, err := client.Connect(streamCtx)
	if err != nil {
		return fmt.Errorf("open agent stream: %w", err)
	}

	hostname, _ := os.Hostname()
	var sendMu sync.Mutex
	safeSend := func(msg *agentv1.AgentMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(msg)
	}

	if err := safeSend(&agentv1.AgentMessage{
		Register: &agentv1.RegisterRequest{
			AgentID:      c.opts.AgentID,
			Hostname:     hostname,
			Version:      c.opts.Version,
			Labels:       c.opts.Labels,
			Concurrency:  int32(c.opts.Concurrency),
			ShellEnabled: c.dispatcher.ShellEnabled(),
		},
	}); err != nil {
		return fmt.Errorf("send register: %w", err)
	}

	ackMsg, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("receive register ack: %w", err)
	}
	if ackMsg == nil || ackMsg.RegisterAck == nil || !ackMsg.RegisterAck.Accepted {
		return fmt.Errorf("agent registration rejected")
	}

	hbInterval := c.opts.Heartbeat
	if ackMsg.RegisterAck.HeartbeatIntervalSeconds > 0 {
		serverInterval := time.Duration(ackMsg.RegisterAck.HeartbeatIntervalSeconds) * time.Second
		if serverInterval < hbInterval {
			hbInterval = serverInterval
		}
	}

	c.logger.Info("agent registered with takt server",
		"agent_id", c.opts.AgentID,
		"server", c.opts.ServerAddr,
		"server_instance", ackMsg.RegisterAck.ServerInstanceID,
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
				if err := safeSend(&agentv1.AgentMessage{
					Heartbeat: &agentv1.Heartbeat{
						AgentID:         c.opts.AgentID,
						ActiveRuns:      activeCount.Load(),
						TimestampUnixMs: time.Now().UTC().UnixMilli(),
					},
				}); err != nil {
					cancelStream()
					return
				}
			}
		}
	}()

	var recvErr error
	for {
		msg, err := stream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				recvErr = err
			}
			break
		}
		if msg == nil {
			continue
		}
		switch {
		case msg.AssignRun != nil:
			assign := msg.AssignRun
			wg.Add(1)
			go func() {
				defer wg.Done()
				activeCount.Add(1)
				defer activeCount.Add(-1)
				c.executeAssigned(streamCtx, assign, safeSend)
			}()
		case msg.CancelRun != nil:
			c.cancelAssigned(msg.CancelRun.RunID)
		}
	}

	close(hbDone)
	cancelStream()
	c.cancelAll()
	wg.Wait()
	return recvErr
}

func (c *Client) executeAssigned(baseCtx context.Context, assign *agentv1.AssignRun, send func(*agentv1.AgentMessage) error) {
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
		_ = send(&agentv1.AgentMessage{
			LogChunk: &agentv1.LogChunk{
				RunID:           assign.RunID,
				Stream:          string(stream),
				Content:         content,
				TimestampUnixMs: time.Now().UTC().UnixMilli(),
			},
		})
	}

	result := c.dispatcher.Execute(runCtx, job, emit)
	resMsg := &agentv1.RunResult{
		RunID:            assign.RunID,
		Status:           string(result.Status),
		ErrorMessage:     result.ErrorMessage,
		FinishedAtUnixMs: time.Now().UTC().UnixMilli(),
	}
	if result.ExitCode != nil {
		resMsg.HasExitCode = true
		resMsg.ExitCode = int32(*result.ExitCode)
	}
	if err := send(&agentv1.AgentMessage{RunResult: resMsg}); err != nil {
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
