package agentv1

import "github.com/MiraiNoShiori/takt/internal/transport"

// Wire protocol types are documented in agent.proto and implemented directly
// over the zero-dependency framed TCP transport (TKT1) in internal/transport.
type (
	RegisterRequest = transport.RegisterRequest
	RegisterAck     = transport.RegisterAck
	Heartbeat       = transport.Heartbeat
	AssignRun       = transport.AssignRun
	CancelRun       = transport.CancelRun
	Ping            = transport.Ping
	LogChunk        = transport.LogChunk
	RunResult       = transport.RunResult
)
