package logbus

import (
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

// Broker defines the log fan-out contract implemented by MemoryBroker (single-node default)
// and RedisBroker (optional multi-node fan-out when TAKT_REDIS_ADDR is configured).
type Broker interface {
	Publish(entry model.RunLog) int
	Subscribe(runID uuid.UUID, afterSeq int64) ([]model.RunLog, <-chan model.RunLog, func())
	CloseRun(runID uuid.UUID)
}
