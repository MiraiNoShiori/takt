package transport

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestFrameRoundtripAndHandshakeTimeout(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	errCh := make(chan error, 1)
	go func() {
		raw, err := lis.Accept()
		if err != nil {
			errCh <- err
			return
		}
		srv := NewConn(raw)
		defer srv.Close()

		_ = srv.SetReadDeadline(time.Now().Add(2 * time.Second))
		f, err := srv.ReadFrame()
		if err != nil {
			errCh <- err
			return
		}
		if f.Type != FrameRegister {
			errCh <- errors.New("unexpected frame type")
			return
		}
		var reg RegisterRequest
		if err := f.Decode(&reg); err != nil {
			errCh <- err
			return
		}
		_ = srv.SetReadDeadline(time.Time{})

		errCh <- srv.SendJSON(FrameRegisterAck, RegisterAck{
			Accepted:                 true,
			Message:                  "ok",
			HeartbeatIntervalSeconds: 10,
			ServerInstanceID:         "srv-test",
		})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cli, err := Dial(ctx, lis.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cli.Close()

	req := RegisterRequest{
		AgentID:      "agent-1",
		Hostname:     "host-1",
		Version:      "0.4.0",
		Token:        "super-secret-token",
		Labels:       map[string]string{"env": "edge"},
		Concurrency:  4,
		ShellEnabled: false,
	}
	if got := req.LogValue().String(); bytes.Contains([]byte(got), []byte("super-secret-token")) {
		t.Fatalf("LogValue leaked token: %s", got)
	}

	if err := cli.SendJSON(FrameRegister, req); err != nil {
		t.Fatalf("SendJSON register: %v", err)
	}
	ackFrame, err := cli.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame ack: %v", err)
	}
	var ack RegisterAck
	if err := ackFrame.Decode(&ack); err != nil {
		t.Fatalf("Decode ack: %v", err)
	}
	if !ack.Accepted || ack.ServerInstanceID != "srv-test" {
		t.Fatalf("unexpected ack: %+v", ack)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("server error: %v", err)
	}
}

func TestRejectInvalidMagicAndOversizedFrame(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	conn := NewConn(c2)

	// 1. Invalid magic
	go func() {
		_, _ = c1.Write([]byte("BAD1\x01\x00\x00\x00\x00\x02{}"))
	}()
	if _, err := conn.ReadFrame(); !errors.Is(err, ErrInvalidMagic) {
		t.Fatalf("expected ErrInvalidMagic, got %v", err)
	}

	// 2. Oversized payload on WriteRaw
	huge := make([]byte, MaxFrameSize+1)
	if err := conn.WriteRaw(FrameLogChunk, 0, huge); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on write, got %v", err)
	}

	// 3. Oversized length header on ReadFrame (fresh pipe after invalid magic)
	c3, c4 := net.Pipe()
	defer c3.Close()
	defer c4.Close()
	conn3 := NewConn(c4)
	go func() {
		_, _ = c3.Write([]byte{'T', 'K', 'T', '1', byte(FrameLogChunk), 0, 0x00, 0x40, 0x00, 0x01})
	}()
	if _, err := conn3.ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on read, got %v", err)
	}
}

func BenchmarkTransportRoundtrip(b *testing.B) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		raw, err := lis.Accept()
		if err != nil {
			return
		}
		srv := NewConn(raw)
		defer srv.Close()
		for {
			f, err := srv.ReadFrame()
			if err != nil {
				return
			}
			if err := srv.WriteRaw(FramePong, 0, f.Payload); err != nil {
				return
			}
		}
	}()

	cli, err := Dial(context.Background(), lis.Addr().String())
	if err != nil {
		b.Fatalf("dial: %v", err)
	}

	ping := Ping{TimestampUnixMs: 123456789}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := cli.SendJSON(FramePing, ping); err != nil {
			b.Fatalf("send: %v", err)
		}
		if _, err := cli.ReadFrame(); err != nil {
			b.Fatalf("read: %v", err)
		}
	}
	b.StopTimer()
	_ = cli.Close()
	<-done
}
