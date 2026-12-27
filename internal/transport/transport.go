package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
)

const (
	// HeaderSize is the fixed 10-byte TKT1 frame header:
	// 4B magic ("TKT1") + 1B type + 1B flags + 4B big-endian payload length.
	HeaderSize = 10

	// MaxFrameSize caps a single wire frame payload at 4 MiB to prevent OOM DoS.
	MaxFrameSize = 4 << 20

	// DefaultHandshakeTimeout limits how long a peer may take to send FrameRegister.
	DefaultHandshakeTimeout = 8 * time.Second
)

var Magic = [4]byte{'T', 'K', 'T', '1'}

var (
	ErrInvalidMagic  = errors.New("transport: invalid frame magic")
	ErrFrameTooLarge = errors.New("transport: frame payload exceeds 4 MiB limit")
	ErrInvalidFrame  = errors.New("transport: invalid frame type")
	ErrConnClosed    = errors.New("transport: connection closed")
)

type FrameType uint8

const (
	FrameRegister    FrameType = 1
	FrameRegisterAck FrameType = 2
	FrameHeartbeat   FrameType = 3
	FramePing        FrameType = 4
	FramePong        FrameType = 5
	FrameAssignRun   FrameType = 6
	FrameCancelRun   FrameType = 7
	FrameLogChunk    FrameType = 8
	FrameRunResult   FrameType = 9
	FrameError       FrameType = 10
)

func (t FrameType) String() string {
	switch t {
	case FrameRegister:
		return "Register"
	case FrameRegisterAck:
		return "RegisterAck"
	case FrameHeartbeat:
		return "Heartbeat"
	case FramePing:
		return "Ping"
	case FramePong:
		return "Pong"
	case FrameAssignRun:
		return "AssignRun"
	case FrameCancelRun:
		return "CancelRun"
	case FrameLogChunk:
		return "LogChunk"
	case FrameRunResult:
		return "RunResult"
	case FrameError:
		return "Error"
	default:
		return fmt.Sprintf("Unknown(%d)", uint8(t))
	}
}

type RegisterRequest struct {
	AgentID      string            `json:"agent_id"`
	Hostname     string            `json:"hostname"`
	Version      string            `json:"version"`
	Token        string            `json:"token,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Concurrency  int32             `json:"concurrency"`
	ShellEnabled bool              `json:"shell_enabled"`
}

// LogValue implements slog.LogValuer so Token is never leaked in structured logs.
func (r RegisterRequest) LogValue() slog.Value {
	tok := ""
	if r.Token != "" {
		tok = "[REDACTED]"
	}
	return slog.GroupValue(
		slog.String("agent_id", r.AgentID),
		slog.String("hostname", r.Hostname),
		slog.String("version", r.Version),
		slog.String("token", tok),
		slog.Any("labels", r.Labels),
		slog.Int("concurrency", int(r.Concurrency)),
		slog.Bool("shell_enabled", r.ShellEnabled),
	)
}

type RegisterAck struct {
	Accepted                 bool   `json:"accepted"`
	Message                  string `json:"message,omitempty"`
	HeartbeatIntervalSeconds int32  `json:"heartbeat_interval_seconds"`
	ServerInstanceID         string `json:"server_instance_id,omitempty"`
}

type Heartbeat struct {
	AgentID         string `json:"agent_id"`
	ActiveRuns      int32  `json:"active_runs"`
	TimestampUnixMs int64  `json:"timestamp_unix_ms"`
}

type Ping struct {
	TimestampUnixMs int64 `json:"timestamp_unix_ms"`
}

type AssignRun struct {
	RunID          string          `json:"run_id"`
	JobID          string          `json:"job_id"`
	JobName        string          `json:"job_name"`
	Kind           string          `json:"kind"`
	SpecJSON       json.RawMessage `json:"spec_json"`
	TimeoutSeconds int32           `json:"timeout_seconds"`
	Attempt        int32           `json:"attempt"`
	TraceParent    string          `json:"trace_parent,omitempty"`
}

type CancelRun struct {
	RunID  string `json:"run_id"`
	Reason string `json:"reason,omitempty"`
}

type LogChunk struct {
	RunID           string `json:"run_id"`
	Stream          string `json:"stream"`
	Content         string `json:"content"`
	TimestampUnixMs int64  `json:"timestamp_unix_ms"`
}

type RunResult struct {
	RunID            string `json:"run_id"`
	Status           string `json:"status"`
	HasExitCode      bool   `json:"has_exit_code"`
	ExitCode         int32  `json:"exit_code"`
	ErrorMessage     string `json:"error_message,omitempty"`
	FinishedAtUnixMs int64  `json:"finished_at_unix_ms"`
}

type ErrorFrame struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type Frame struct {
	Type    FrameType
	Flags   byte
	Payload []byte
}

var encodeBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 1024))
	},
}

// Conn is a concurrency-safe framed bidirectional TCP connection using the TKT1 protocol.
type Conn struct {
	raw       net.Conn
	readMu    sync.Mutex
	br        *bufio.Reader
	writeMu   sync.Mutex
	bw        *bufio.Writer
	closeOnce sync.Once
	closed    bool
}

// NewConn wraps an established net.Conn with buffered TKT1 framing.
func NewConn(raw net.Conn) *Conn {
	return &Conn{
		raw: raw,
		br:  bufio.NewReaderSize(raw, 32*1024),
		bw:  bufio.NewWriterSize(raw, 32*1024),
	}
}

// Dial connects to addr over TCP and returns a framed Conn.
func Dial(ctx context.Context, addr string) (*Conn, error) {
	dialer := net.Dialer{
		Timeout:   DefaultHandshakeTimeout,
		KeepAlive: 15 * time.Second,
	}
	raw, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	return NewConn(raw), nil
}

func (c *Conn) RemoteAddr() net.Addr {
	return c.raw.RemoteAddr()
}

func (c *Conn) LocalAddr() net.Addr {
	return c.raw.LocalAddr()
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.raw.SetReadDeadline(t)
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.raw.SetWriteDeadline(t)
}

func (c *Conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.writeMu.Lock()
		c.closed = true
		c.writeMu.Unlock()
		err = c.raw.Close()
	})
	return err
}

// SendJSON encodes v as JSON and writes a TKT1 frame atomically.
func (c *Conn) SendJSON(frameType FrameType, v any) error {
	buf := encodeBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 64*1024 {
			encodeBufPool.Put(buf)
		}
	}()

	if v != nil {
		enc := json.NewEncoder(buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(v); err != nil {
			return fmt.Errorf("encode %s frame: %w", frameType, err)
		}
		// Trim trailing newline added by json.Encoder for clean wire bytes.
		b := buf.Bytes()
		if len(b) > 0 && b[len(b)-1] == '\n' {
			buf.Truncate(len(b) - 1)
		}
	}

	payload := buf.Bytes()
	return c.WriteRaw(frameType, 0, payload)
}

// WriteRaw writes a raw frame header and payload bytes and flushes the buffered writer.
func (c *Conn) WriteRaw(frameType FrameType, flags byte, payload []byte) error {
	if len(payload) > MaxFrameSize {
		return ErrFrameTooLarge
	}

	var hdr [HeaderSize]byte
	copy(hdr[0:4], Magic[:])
	hdr[4] = byte(frameType)
	hdr[5] = flags
	binary.BigEndian.PutUint32(hdr[6:10], uint32(len(payload)))

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed {
		return ErrConnClosed
	}
	if _, err := c.bw.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := c.bw.Write(payload); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

// ReadFrame reads and validates the next TKT1 frame from the stream.
func (c *Conn) ReadFrame() (Frame, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return Frame{}, err
	}
	if hdr[0] != Magic[0] || hdr[1] != Magic[1] || hdr[2] != Magic[2] || hdr[3] != Magic[3] {
		return Frame{}, ErrInvalidMagic
	}
	frameType := FrameType(hdr[4])
	if frameType < FrameRegister || frameType > FrameError {
		return Frame{}, fmt.Errorf("%w: %d", ErrInvalidFrame, hdr[4])
	}
	flags := hdr[5]
	length := binary.BigEndian.Uint32(hdr[6:10])
	if length > MaxFrameSize {
		return Frame{}, fmt.Errorf("%w: %d bytes", ErrFrameTooLarge, length)
	}

	var payload []byte
	if length > 0 {
		payload = make([]byte, length)
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return Frame{}, err
		}
	}
	return Frame{
		Type:    frameType,
		Flags:   flags,
		Payload: payload,
	}, nil
}

// Decode decodes the frame's JSON payload into dst.
func (f Frame) Decode(dst any) error {
	if len(f.Payload) == 0 {
		return errors.New("transport: empty frame payload")
	}
	return json.Unmarshal(f.Payload, dst)
}
