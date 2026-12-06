package agentv1

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

// CodecName identifies the JSON gRPC codec shared by Takt server and remote agents.
// Using an explicit gRPC codec allows running standard HTTP/2 gRPC bidirectional streams
// while keeping the repository buildable without requiring external protoc codegen.
const CodecName = "takt-json"

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

func (jsonCodec) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

func (jsonCodec) Name() string {
	return CodecName
}

func init() {
	encoding.RegisterCodec(jsonCodec{})
}

// CallOptions returns standard gRPC call options configured with the Takt codec.
func CallOptions() []grpc.CallOption {
	return []grpc.CallOption{grpc.ForceCodec(jsonCodec{})}
}

// ServerOptions returns standard gRPC server options configured with the Takt codec.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.ForceServerCodec(jsonCodec{})}
}

// AgentMessage mirrors takt.agent.v1.AgentMessage in agent.proto.
type AgentMessage struct {
	Register  *RegisterRequest `json:"register,omitempty"`
	Heartbeat *Heartbeat       `json:"heartbeat,omitempty"`
	LogChunk  *LogChunk        `json:"log_chunk,omitempty"`
	RunResult *RunResult       `json:"run_result,omitempty"`
}

// ServerMessage mirrors takt.agent.v1.ServerMessage in agent.proto.
type ServerMessage struct {
	RegisterAck *RegisterAck `json:"register_ack,omitempty"`
	AssignRun   *AssignRun   `json:"assign_run,omitempty"`
	CancelRun   *CancelRun   `json:"cancel_run,omitempty"`
	Ping        *Ping        `json:"ping,omitempty"`
}

type RegisterRequest struct {
	AgentID      string            `json:"agent_id"`
	Hostname     string            `json:"hostname"`
	Version      string            `json:"version"`
	Labels       map[string]string `json:"labels,omitempty"`
	Concurrency  int32             `json:"concurrency"`
	ShellEnabled bool              `json:"shell_enabled"`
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

type Ping struct {
	TimestampUnixMs int64 `json:"timestamp_unix_ms"`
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

const AgentService_Connect_FullMethodName = "/takt.agent.v1.AgentService/Connect"

type AgentServiceClient interface {
	Connect(ctx context.Context, opts ...grpc.CallOption) (AgentService_ConnectClient, error)
}

type agentServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewAgentServiceClient(cc grpc.ClientConnInterface) AgentServiceClient {
	return &agentServiceClient{cc: cc}
}

func (c *agentServiceClient) Connect(ctx context.Context, opts ...grpc.CallOption) (AgentService_ConnectClient, error) {
	allOpts := append(CallOptions(), opts...)
	stream, err := c.cc.NewStream(ctx, &AgentService_ServiceDesc.Streams[0], AgentService_Connect_FullMethodName, allOpts...)
	if err != nil {
		return nil, err
	}
	return &agentServiceConnectClient{ClientStream: stream}, nil
}

type AgentService_ConnectClient interface {
	Send(*AgentMessage) error
	Recv() (*ServerMessage, error)
	grpc.ClientStream
}

type agentServiceConnectClient struct {
	grpc.ClientStream
}

func (x *agentServiceConnectClient) Send(m *AgentMessage) error {
	return x.ClientStream.SendMsg(m)
}

func (x *agentServiceConnectClient) Recv() (*ServerMessage, error) {
	m := new(ServerMessage)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type AgentServiceServer interface {
	Connect(AgentService_ConnectServer) error
}

type AgentService_ConnectServer interface {
	Send(*ServerMessage) error
	Recv() (*AgentMessage, error)
	grpc.ServerStream
}

type agentServiceConnectServer struct {
	grpc.ServerStream
}

func (x *agentServiceConnectServer) Send(m *ServerMessage) error {
	return x.ServerStream.SendMsg(m)
}

func (x *agentServiceConnectServer) Recv() (*AgentMessage, error) {
	m := new(AgentMessage)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func RegisterAgentServiceServer(s grpc.ServiceRegistrar, srv AgentServiceServer) {
	s.RegisterService(&AgentService_ServiceDesc, srv)
}

func _AgentService_Connect_Handler(srv any, stream grpc.ServerStream) error {
	return srv.(AgentServiceServer).Connect(&agentServiceConnectServer{ServerStream: stream})
}

var AgentService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "takt.agent.v1.AgentService",
	HandlerType: (*AgentServiceServer)(nil),
	Methods:     []grpc.MethodDesc{},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Connect",
			Handler:       _AgentService_Connect_Handler,
			ServerStreams: true,
			ClientStreams: true,
		},
	},
	Metadata: "proto/agent/v1/agent.proto",
}
