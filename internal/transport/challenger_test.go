package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"testing"
)

func TestChallenger_ExactMaxFrameAndOversizedBoundary(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	srv := NewConn(c1)
	cli := NewConn(c2)

	// 1. Exact MaxFrameSize (4 MiB) must succeed.
	exactPayload := make([]byte, MaxFrameSize)
	exactPayload[0] = 'A'
	exactPayload[len(exactPayload)-1] = 'Z'

	errCh := make(chan error, 1)
	go func() {
		errCh <- cli.WriteRaw(FrameLogChunk, 0, exactPayload)
	}()

	frame, err := srv.ReadFrame()
	if err != nil {
		t.Fatalf("expected exact 4 MiB frame to succeed, got %v", err)
	}
	if len(frame.Payload) != MaxFrameSize || frame.Payload[0] != 'A' || frame.Payload[MaxFrameSize-1] != 'Z' {
		t.Fatalf("exact 4 MiB frame payload mismatch: len=%d", len(frame.Payload))
	}
	if wErr := <-errCh; wErr != nil {
		t.Fatalf("WriteRaw exact 4 MiB failed: %v", wErr)
	}

	// 2. MaxFrameSize + 1 on WriteRaw must return ErrFrameTooLarge.
	if err := cli.WriteRaw(FrameLogChunk, 0, make([]byte, MaxFrameSize+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on WriteRaw(4MiB+1), got %v", err)
	}

	// 3. Invalid frame type (0 and 11) must return ErrInvalidFrame.
	c3, c4 := net.Pipe()
	defer c3.Close()
	defer c4.Close()
	srv2 := NewConn(c4)
	go func() {
		var hdr [HeaderSize]byte
		copy(hdr[0:4], Magic[:])
		hdr[4] = 99 // invalid frame type
		binary.BigEndian.PutUint32(hdr[6:10], 2)
		_, _ = c3.Write(append(hdr[:], '{', '}'))
	}()
	if _, err := srv2.ReadFrame(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("expected ErrInvalidFrame for type 99, got %v", err)
	}
}

func TestChallenger_DialCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Dial(ctx, "127.0.0.1:1"); err == nil {
		t.Fatal("expected Dial with canceled context to fail")
	}
}
