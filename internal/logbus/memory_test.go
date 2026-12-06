package logbus

import (
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

func TestMemoryBroker_ReplayLiveAndClose(t *testing.T) {
	broker := NewMemoryBroker(4, 10)
	runID := uuid.New()

	broker.Publish(model.RunLog{RunID: runID, Seq: 1, Stream: model.LogStdout, Content: "line1", CreatedAt: time.Now()})
	broker.Publish(model.RunLog{RunID: runID, Seq: 2, Stream: model.LogStdout, Content: "line2", CreatedAt: time.Now()})

	replay, ch, unsub := broker.Subscribe(runID, 1)
	defer unsub()

	if len(replay) != 1 || replay[0].Seq != 2 {
		t.Fatalf("expected replay [seq=2], got %+v", replay)
	}

	broker.Publish(model.RunLog{RunID: runID, Seq: 3, Stream: model.LogStderr, Content: "line3", CreatedAt: time.Now()})

	select {
	case entry := <-ch:
		if entry.Seq != 3 || entry.Content != "line3" {
			t.Fatalf("unexpected live entry: %+v", entry)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live entry")
	}

	broker.CloseRun(runID)

	select {
	case _, open := <-ch:
		if open {
			t.Fatal("expected subscriber channel to close after CloseRun")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for channel close")
	}
}

func TestMemoryBroker_BackpressureDoesNotBlockPublisher(t *testing.T) {
	broker := NewMemoryBroker(2, 10)
	runID := uuid.New()

	_, _, unsub := broker.Subscribe(runID, 0)
	defer unsub()

	droppedTotal := 0
	for i := int64(1); i <= 10; i++ {
		droppedTotal += broker.Publish(model.RunLog{RunID: runID, Seq: i, Stream: model.LogStdout, Content: "chunk"})
	}
	if droppedTotal == 0 {
		t.Fatal("expected slow subscriber to drop overflow messages instead of blocking")
	}
}
