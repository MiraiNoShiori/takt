package agent_test

import (
	"context"
	"encoding/binary"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/agent"
	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/transport"
)

func TestChallenger_StalledSocketsWrongTokensAndOversizedFramesNoGoroutineLeak(t *testing.T) {
	store := newMemAgentStore()
	broker := logbus.NewMemoryBroker(32, 32)
	hub := agent.NewHub(store, broker, agent.HubOptions{
		ServerInstanceID:  "challenger-srv",
		AgentToken:        "correct-bearer-secret-12345",
		PollInterval:      30 * time.Millisecond,
		LeaseDuration:     5 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
		HandshakeTimeout:  120 * time.Millisecond,
	})

	addr, stopTransport := startTestTransport(t, hub)
	defer stopTransport()

	hubCtx, cancelHub := context.WithCancel(context.Background())
	defer cancelHub()
	go hub.Run(hubCtx)

	// Warm up runtime and settle baseline goroutine count.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	// 1. Burst of stalled unauthenticated TCP sockets (both zero-byte and partial-header).
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Errorf("dial stalled #%d: %v", idx, err)
				return
			}
			defer conn.Close()
			if idx%2 == 1 {
				// Partial magic header, then stall.
				_, _ = conn.Write([]byte("TKT"))
			}
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			buf := make([]byte, 32)
			_, readErr := conn.Read(buf)
			if readErr == nil {
				t.Errorf("stalled socket #%d was not closed by hub", idx)
			}
		}(i)
	}
	wg.Wait()

	// 2. Wrong Bearer tokens (empty, wrong value, prefix match) must all be rejected.
	for _, badTok := range []string{"", "wrong-token", "correct-bearer-secret-1234", "correct-bearer-secret-123456"} {
		cli := agent.NewClient(executor.NewDispatcher(false, true, 4096), agent.ClientOptions{
			ServerAddr: addr,
			AgentID:    "bad-auth-agent",
			Token:      badTok,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := cli.RunOnce(ctx)
		cancel()
		if err == nil {
			t.Fatalf("expected token %q to be rejected", badTok)
		}
	}
	if hub.OnlineCount() != 0 {
		t.Fatalf("expected 0 online agents after failed auth, got %d", hub.OnlineCount())
	}

	// 3. Oversized frame (>4 MiB) sent directly over raw TCP socket must be rejected & closed cleanly.
	raw, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial oversized frame peer: %v", err)
	}
	var hdr [transport.HeaderSize]byte
	copy(hdr[0:4], transport.Magic[:])
	hdr[4] = byte(transport.FrameRegister)
	binary.BigEndian.PutUint32(hdr[6:10], transport.MaxFrameSize+1)
	if _, err := raw.Write(hdr[:]); err != nil {
		_ = raw.Close()
		t.Fatalf("write oversized header: %v", err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := raw.Read(make([]byte, 16)); err == nil {
		_ = raw.Close()
		t.Fatal("expected hub to close connection on >4 MiB frame")
	}
	_ = raw.Close()

	// 4. First frame != FrameRegister must be rejected with RegisterAck{Accepted:false} and closed.
	rawWrongFirst, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial wrong-first-frame peer: %v", err)
	}
	fc := transport.NewConn(rawWrongFirst)
	_ = fc.SendJSON(transport.FrameHeartbeat, transport.Heartbeat{AgentID: "x"})
	_ = fc.SetReadDeadline(time.Now().Add(time.Second))
	ackF, ackErr := fc.ReadFrame()
	if ackErr == nil && ackF.Type == transport.FrameRegisterAck {
		var ack transport.RegisterAck
		if err := ackF.Decode(&ack); err == nil && ack.Accepted {
			t.Fatal("expected RegisterAck{Accepted:false} for non-Register first frame")
		}
	}
	_ = fc.Close()

	// 5. Hub must remain healthy for a valid agent and not leak goroutines.
	validCtx, cancelValid := context.WithCancel(context.Background())
	validCli := agent.NewClient(executor.NewDispatcher(false, true, 4096), agent.ClientOptions{
		ServerAddr: addr,
		AgentID:    "healthy-agent",
		Token:      "correct-bearer-secret-12345",
		Heartbeat:  200 * time.Millisecond,
	})
	doneValid := make(chan error, 1)
	go func() {
		doneValid <- validCli.RunOnce(validCtx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && hub.OnlineCount() != 1 {
		time.Sleep(15 * time.Millisecond)
	}
	if hub.OnlineCount() != 1 {
		t.Fatalf("expected valid agent to connect after adversarial probes, online=%d", hub.OnlineCount())
	}
	cancelValid()
	<-doneValid

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && hub.OnlineCount() != 0 {
		time.Sleep(15 * time.Millisecond)
	}

	// Allow closed connection goroutines to exit cleanly.
	time.Sleep(150 * time.Millisecond)
	runtime.GC()
	afterGoroutines := runtime.NumGoroutine()
	if afterGoroutines > baseGoroutines+4 {
		t.Fatalf("possible goroutine leak after stalled/rejected peers: base=%d after=%d", baseGoroutines, afterGoroutines)
	}
}
