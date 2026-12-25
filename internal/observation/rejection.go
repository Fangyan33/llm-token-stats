package observation

import (
	"context"
	"time"

	pb "github.com/Fangyan33/llm-token-stats/gen/observation/v1"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/pkg/requestid"
	"github.com/Fangyan33/llm-token-stats/pkg/routeinfo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ReportRejection bypasses body parsing, customer lookup and quota charging.
// The acknowledgement only confirms submission to the existing bounded sink.
func (s *Server) ReportRejection(ctx context.Context, r *pb.Rejection) (*pb.RejectionAck, error) {
	now := time.Now().UnixMilli()
	if r == nil || proto.Size(r) > 8192 || len(r.ProtoReflect().GetUnknown()) != 0 ||
		r.HttpStatus < 400 || r.HttpStatus > 599 || r.StartedMs < 1 || r.FinishedMs < r.StartedMs || r.FinishedMs > now+300000 ||
		!validString(r.GatewayInstanceId, 128) || len(r.Authority) > 512 || len(r.UpstreamCluster) > 1024 ||
		r.XRequestId != "" && !requestid.Valid(r.XRequestId) {
		return nil, status.Error(codes.InvalidArgument, "invalid rejection")
	}
	if !events.Has(s.Cfg.AcceptedConfigs, "collection-v1") {
		return nil, status.Error(codes.FailedPrecondition, "unregistered config")
	}
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if !s.reserve(16384) {
		s.Health.Count("rejection_dropped")
		return nil, status.Error(codes.ResourceExhausted, "busy")
	}
	defer s.bytes.Add(-16384)
	id, err := s.newID()
	if err != nil {
		return nil, status.Error(codes.Unavailable, "id unavailable")
	}
	st := &pb.Start{RequestAuthority: r.Authority, UpstreamCluster: &r.UpstreamCluster, PoolServiceId: r.PoolServiceId, PoolProviderId: r.PoolProviderId, PoolProviderName: r.PoolProviderName}
	e := s.emptySnapshot(st, "lookup_not_implemented")
	e.CustomerMappingStatus = "lookup_not_implemented"
	s.localService(&e, st)
	e.SchemaVersion, e.EventType, e.EventID = events.SchemaVersion, "request_started", id+":start"
	e.ObservationID, e.ObservationScope = id, "gateway_response"
	e.GatewayInstanceID, e.ProducerID = r.GatewayInstanceId, s.Cfg.ProducerID
	e.ConfigVersion, e.AdapterID, e.RouteName = "collection-v1", "chat_completions_v1", routeinfo.Name(r.RouteName)
	if r.XRequestId != "" {
		e.XRequestID = &r.XRequestId
	}
	e.RequestStartedAtMs, e.EventCreatedAtMs = r.StartedMs, now
	e.UsageStatus, e.RawUsageJSON = "not_applicable", "{}"
	e.AnomalyCodes = []string{"identity_invalid"}

	// One gateway report carries both timestamps. Freeze the start before adding response fields.
	start := e
	s.Sink.Emit(&start)
	e.EventType, e.EventID = "usage_observed", id+":usage"
	e.RequestFinishedAtMs = &r.FinishedMs
	e.ObservationEndedAtMs = &now
	e.HTTPStatus = events.Ptr(int64(r.HttpStatus))
	e.TerminalObserved, e.ObservationStatus, e.BusinessOutcome = true, events.Ptr("complete"), events.Ptr("response_complete")
	e.Usage, e.UsageStatus = events.Unknown(), "unknown"
	e.AnomalyCodes = []string{"identity_invalid", "missing_usage"}
	s.Sink.Emit(&e)
	s.Health.Count("rejection_submitted")
	return &pb.RejectionAck{}, nil
}
