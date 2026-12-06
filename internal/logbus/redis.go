package logbus

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

const redisChannelPrefix = "takt:logs:"

type redisEnvelope struct {
	Origin string        `json:"origin"`
	Kind   string        `json:"kind"` // "log" or "close"
	RunID  uuid.UUID     `json:"run_id"`
	Entry  *model.RunLog `json:"entry,omitempty"`
}

// RedisBroker adds cross-node Pub/Sub fan-out on top of MemoryBroker using raw RESP2 over TCP.
// Zero third-party Redis driver is required; local MemoryBroker still protects slow SSE clients.
type RedisBroker struct {
	addr     string
	password string
	db       int
	originID string
	local    *MemoryBroker
	logger   *slog.Logger

	pubCh  chan redisEnvelope
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewRedisBroker(addr, password string, db int, bufferSize, historyCap int, logger *slog.Logger) *RedisBroker {
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &RedisBroker{
		addr:     strings.TrimSpace(addr),
		password: password,
		db:       db,
		originID: uuid.NewString(),
		local:    NewMemoryBroker(bufferSize, historyCap),
		logger:   logger,
		pubCh:    make(chan redisEnvelope, 512),
		ctx:      ctx,
		cancel:   cancel,
	}
	b.wg.Add(2)
	go b.publishLoop()
	go b.subscribeLoop()
	return b
}

func (b *RedisBroker) Publish(entry model.RunLog) int {
	dropped := b.local.Publish(entry)
	env := redisEnvelope{
		Origin: b.originID,
		Kind:   "log",
		RunID:  entry.RunID,
		Entry:  &entry,
	}
	select {
	case b.pubCh <- env:
	default:
		dropped++
	}
	return dropped
}

func (b *RedisBroker) Subscribe(runID uuid.UUID, afterSeq int64) ([]model.RunLog, <-chan model.RunLog, func()) {
	return b.local.Subscribe(runID, afterSeq)
}

func (b *RedisBroker) CloseRun(runID uuid.UUID) {
	b.local.CloseRun(runID)
	env := redisEnvelope{
		Origin: b.originID,
		Kind:   "close",
		RunID:  runID,
	}
	select {
	case b.pubCh <- env:
	default:
	}
}

// Close terminates background Redis publish/subscribe goroutines cleanly.
func (b *RedisBroker) Close() {
	b.cancel()
	b.wg.Wait()
}

func (b *RedisBroker) publishLoop() {
	defer b.wg.Done()

	var conn net.Conn
	var r *bufio.Reader
	closeConn := func() {
		if conn != nil {
			_ = conn.Close()
			conn = nil
			r = nil
		}
	}
	defer closeConn()

	for {
		select {
		case <-b.ctx.Done():
			return
		case env := <-b.pubCh:
			payload, err := json.Marshal(env)
			if err != nil {
				continue
			}
			channel := redisChannelPrefix + env.RunID.String()

			if conn == nil {
				c, br, dialErr := b.dialAndAuth(b.ctx)
				if dialErr != nil {
					b.logger.Warn("redis logbus publish dial failed", "addr", b.addr, "err", dialErr)
					continue
				}
				conn, r = c, br
			}

			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			if err := writeRESPCommand(conn, "PUBLISH", channel, string(payload)); err != nil {
				b.logger.Warn("redis logbus publish write failed", "err", err)
				closeConn()
				continue
			}
			if _, err := readRESPValue(r); err != nil {
				b.logger.Warn("redis logbus publish read failed", "err", err)
				closeConn()
				continue
			}
		}
	}
}

func (b *RedisBroker) subscribeLoop() {
	defer b.wg.Done()

	backoff := 200 * time.Millisecond
	for {
		if b.ctx.Err() != nil {
			return
		}
		if err := b.runSubscriberOnce(); err != nil && b.ctx.Err() == nil {
			b.logger.Warn("redis logbus subscriber disconnected; reconnecting", "addr", b.addr, "err", err)
		}
		select {
		case <-b.ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 3*time.Second {
				backoff *= 2
			}
		}
	}
}

func (b *RedisBroker) runSubscriberOnce() error {
	conn, r, err := b.dialAndAuth(b.ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	// Interrupt blocked Read when context is canceled.
	done := make(chan struct{})
	go func() {
		select {
		case <-b.ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	defer close(done)

	_ = conn.SetDeadline(time.Time{})
	if err := writeRESPCommand(conn, "PSUBSCRIBE", redisChannelPrefix+"*"); err != nil {
		return err
	}

	for {
		val, err := readRESPValue(r)
		if err != nil {
			return err
		}
		arr, ok := val.([]any)
		if !ok || len(arr) < 4 {
			continue
		}
		msgType, _ := arr[0].(string)
		if msgType != "pmessage" {
			continue
		}
		rawPayload, _ := arr[3].(string)
		var env redisEnvelope
		if err := json.Unmarshal([]byte(rawPayload), &env); err != nil {
			continue
		}
		if env.Origin == b.originID {
			continue
		}
		switch env.Kind {
		case "log":
			if env.Entry != nil {
				b.local.Publish(*env.Entry)
			}
		case "close":
			b.local.CloseRun(env.RunID)
		}
	}
}

func (b *RedisBroker) dialAndAuth(ctx context.Context) (net.Conn, *bufio.Reader, error) {
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", b.addr)
	if err != nil {
		return nil, nil, err
	}
	r := bufio.NewReader(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	if b.password != "" {
		if err := writeRESPCommand(conn, "AUTH", b.password); err != nil {
			_ = conn.Close()
			return nil, nil, err
		}
		if _, err := readRESPValue(r); err != nil {
			_ = conn.Close()
			return nil, nil, fmt.Errorf("redis auth: %w", err)
		}
	}
	if b.db > 0 {
		if err := writeRESPCommand(conn, "SELECT", strconv.Itoa(b.db)); err != nil {
			_ = conn.Close()
			return nil, nil, err
		}
		if _, err := readRESPValue(r); err != nil {
			_ = conn.Close()
			return nil, nil, fmt.Errorf("redis select db %d: %w", b.db, err)
		}
	}
	return conn, r, nil
}

func writeRESPCommand(w io.Writer, args ...string) error {
	var sb strings.Builder
	sb.WriteString("*")
	sb.WriteString(strconv.Itoa(len(args)))
	sb.WriteString("\r\n")
	for _, arg := range args {
		sb.WriteString("$")
		sb.WriteString(strconv.Itoa(len(arg)))
		sb.WriteString("\r\n")
		sb.WriteString(arg)
		sb.WriteString("\r\n")
	}
	_, err := io.WriteString(w, sb.String())
	return err
}

func readRESPValue(r *bufio.Reader) (any, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	line, err := readRESPLine(r)
	if err != nil {
		return nil, err
	}
	switch prefix {
	case '+':
		return line, nil
	case '-':
		return nil, errors.New(line)
	case ':':
		return strconv.ParseInt(line, 10, 64)
	case '$':
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		arr := make([]any, 0, n)
		for i := 0; i < n; i++ {
			item, err := readRESPValue(r)
			if err != nil {
				return nil, err
			}
			arr = append(arr, item)
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("unexpected RESP prefix %q", prefix)
	}
}

func readRESPLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}
