package logbus

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

// fakeRedisPubSub is an in-process RESP2 server supporting AUTH, PSUBSCRIBE, and PUBLISH for tests.
type fakeRedisPubSub struct {
	ln       net.Listener
	password string

	mu   sync.Mutex
	subs []net.Conn
}

func startFakeRedis(t *testing.T, password string) *fakeRedisPubSub {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake redis: %v", err)
	}
	s := &fakeRedisPubSub{ln: ln, password: password}
	go s.acceptLoop()
	t.Cleanup(func() {
		_ = ln.Close()
		s.mu.Lock()
		for _, c := range s.subs {
			_ = c.Close()
		}
		s.mu.Unlock()
	})
	return s
}

func (s *fakeRedisPubSub) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *fakeRedisPubSub) handleConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		val, err := readRESPValue(r)
		if err != nil {
			return
		}
		arr, ok := val.([]any)
		if !ok || len(arr) == 0 {
			return
		}
		cmd := strings.ToUpper(fmt.Sprint(arr[0]))
		switch cmd {
		case "AUTH":
			if len(arr) >= 2 && fmt.Sprint(arr[1]) == s.password {
				_, _ = conn.Write([]byte("+OK\r\n"))
			} else {
				_, _ = conn.Write([]byte("-ERR invalid password\r\n"))
			}
		case "SELECT":
			_, _ = conn.Write([]byte("+OK\r\n"))
		case "PSUBSCRIBE":
			pattern := fmt.Sprint(arr[1])
			s.mu.Lock()
			s.subs = append(s.subs, conn)
			s.mu.Unlock()
			_ = writeRESPCommand(conn, "psubscribe", pattern, "1")
		case "PUBLISH":
			channel := fmt.Sprint(arr[1])
			payload := fmt.Sprint(arr[2])
			s.mu.Lock()
			for _, sub := range s.subs {
				_ = writeRESPCommand(sub, "pmessage", redisChannelPrefix+"*", channel, payload)
			}
			count := len(s.subs)
			s.mu.Unlock()
			_, _ = fmt.Fprintf(conn, ":%d\r\n", count)
		}
	}
}

func TestRedisBroker_CrossNodeFanOutAndClose(t *testing.T) {
	srv := startFakeRedis(t, "secret-pass")

	nodeA := NewRedisBroker(srv.ln.Addr().String(), "secret-pass", 0, 16, 32, nil)
	defer nodeA.Close()
	nodeB := NewRedisBroker(srv.ln.Addr().String(), "secret-pass", 0, 16, 32, nil)
	defer nodeB.Close()

	// Wait briefly for both PSUBSCRIBE connections to register.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		n := len(srv.subs)
		srv.mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	runID := uuid.New()
	_, chB, unsubB := nodeB.Subscribe(runID, 0)
	defer unsubB()

	nodeA.Publish(model.RunLog{
		RunID:     runID,
		Seq:       1,
		Stream:    model.LogStdout,
		Content:   "hello across nodes",
		CreatedAt: time.Now().UTC(),
	})

	select {
	case got := <-chB:
		if got.Content != "hello across nodes" || got.Seq != 1 {
			t.Fatalf("unexpected log received on nodeB: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for cross-node log delivery")
	}

	nodeA.CloseRun(runID)
	select {
	case _, open := <-chB:
		if open {
			t.Fatalf("expected subscriber channel on nodeB to close after CloseRun")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for cross-node CloseRun")
	}
}
