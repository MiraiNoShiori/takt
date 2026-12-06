package logbus

import (
	"sync"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

const (
	defaultBufferSize = 128
	defaultHistoryCap = 256
)

type runTopic struct {
	closed  bool
	history []model.RunLog
	subs    map[chan model.RunLog]struct{}
}

// MemoryBroker is an in-process pub/sub log broker for M1 single-node SSE streaming.
// Slow subscribers drop messages rather than blocking running jobs.
type MemoryBroker struct {
	mu         sync.RWMutex
	topics     map[uuid.UUID]*runTopic
	bufferSize int
	historyCap int
}

func NewMemoryBroker(bufferSize, historyCap int) *MemoryBroker {
	if bufferSize <= 0 {
		bufferSize = defaultBufferSize
	}
	if historyCap <= 0 {
		historyCap = defaultHistoryCap
	}
	return &MemoryBroker{
		topics:     make(map[uuid.UUID]*runTopic),
		bufferSize: bufferSize,
		historyCap: historyCap,
	}
}

// Publish appends a log entry to the in-memory ring buffer and fans it out to subscribers without blocking.
func (b *MemoryBroker) Publish(entry model.RunLog) (dropped int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	topic := b.getOrCreateTopicLocked(entry.RunID)
	if topic.closed {
		return 0
	}

	if len(topic.history) >= b.historyCap {
		copy(topic.history, topic.history[1:])
		topic.history[len(topic.history)-1] = entry
	} else {
		topic.history = append(topic.history, entry)
	}

	for ch := range topic.subs {
		select {
		case ch <- entry:
		default:
			dropped++
		}
	}
	return dropped
}

// Subscribe returns buffered history (with seq > afterSeq), a live channel, and an unsubscribe function.
func (b *MemoryBroker) Subscribe(runID uuid.UUID, afterSeq int64) ([]model.RunLog, <-chan model.RunLog, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()

	topic := b.getOrCreateTopicLocked(runID)

	var replay []model.RunLog
	for _, entry := range topic.history {
		if entry.Seq > afterSeq {
			replay = append(replay, entry)
		}
	}

	ch := make(chan model.RunLog, b.bufferSize)
	if topic.closed {
		close(ch)
		return replay, ch, func() {}
	}

	topic.subs[ch] = struct{}{}

	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			t, ok := b.topics[runID]
			if !ok {
				return
			}
			if _, exists := t.subs[ch]; exists {
				delete(t.subs, ch)
				close(ch)
			}
			if t.closed && len(t.subs) == 0 {
				delete(b.topics, runID)
			}
		})
	}

	return replay, ch, unsubscribe
}

// CloseRun signals end-of-stream to all subscribers of runID and releases topic state.
func (b *MemoryBroker) CloseRun(runID uuid.UUID) {
	b.mu.Lock()
	defer b.mu.Unlock()

	topic, ok := b.topics[runID]
	if !ok || topic.closed {
		return
	}
	topic.closed = true
	for ch := range topic.subs {
		close(ch)
		delete(topic.subs, ch)
	}
	delete(b.topics, runID)
}

func (b *MemoryBroker) getOrCreateTopicLocked(runID uuid.UUID) *runTopic {
	topic, ok := b.topics[runID]
	if !ok {
		topic = &runTopic{
			subs: make(map[chan model.RunLog]struct{}),
		}
		b.topics[runID] = topic
	}
	return topic
}
