package gateway

import (
	"context"
	"errors"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/model"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// GRPCServer exposes VehicleGatewayService over gRPC alongside REST.
type GRPCServer struct {
	autostreamv1.UnimplementedVehicleGatewayServiceServer
	svc *Service
}

// NewGRPCServer builds an OpenTelemetry-instrumented gRPC server with reflection enabled.
func NewGRPCServer(svc *Service) *grpc.Server {
	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	autostreamv1.RegisterVehicleGatewayServiceServer(srv, &GRPCServer{svc: svc})
	reflection.Register(srv)
	return srv
}

func (g *GRPCServer) GetVehicleState(ctx context.Context, req *autostreamv1.GetVehicleStateRequest) (*autostreamv1.VehicleStateResponse, error) {
	st, err := g.svc.GetVehicleState(ctx, req.GetVin())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return &autostreamv1.VehicleStateResponse{
		Vin:               st.VIN,
		Timestamp:         timestamppb.New(st.Timestamp),
		UpdatedAt:         timestamppb.New(st.UpdatedAt),
		SpeedKmh:          st.SpeedKmh,
		BatterySocPercent: st.BatterySoC,
		CurrentLocation: &autostreamv1.Location{
			Latitude:  st.Latitude,
			Longitude: st.Longitude,
		},
		DriverDoorLocked: st.DriverDoorLocked,
		DtcList:          st.DTCList,
		IngestLatencyMs:  st.IngestLatencyMs,
	}, nil
}

func (g *GRPCServer) SendVehicleCommand(ctx context.Context, req *autostreamv1.SendVehicleCommandRequest) (*autostreamv1.CommandStatusResponse, error) {
	rec, _, err := g.svc.SendCommand(ctx, req.GetVin(), req.GetCommandId(), req.GetAction())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return toProtoCommandStatus(rec), nil
}

func (g *GRPCServer) GetCommandStatus(ctx context.Context, req *autostreamv1.GetCommandStatusRequest) (*autostreamv1.CommandStatusResponse, error) {
	rec, err := g.svc.GetCommandStatus(ctx, req.GetVin(), req.GetCommandId())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return toProtoCommandStatus(rec), nil
}

func toProtoCommandStatus(rec *model.CommandRecord) *autostreamv1.CommandStatusResponse {
	resp := &autostreamv1.CommandStatusResponse{
		CommandId: rec.CommandID,
		Vin:       rec.VIN,
		Action:    rec.Action,
		Status:    string(rec.Status),
		Message:   rec.Message,
		TraceId:   rec.TraceID,
		CreatedAt: timestamppb.New(rec.CreatedAt),
		ExpiresAt: timestamppb.New(rec.ExpiresAt),
	}
	if rec.DeliveredAt != nil {
		resp.DeliveredAt = timestamppb.New(*rec.DeliveredAt)
	}
	if rec.ExecutedAt != nil {
		resp.ExecutedAt = timestamppb.New(*rec.ExecutedAt)
	}
	return resp
}

func mapGRPCError(err error) error {
	switch {
	case errors.Is(err, ErrInvalidVIN), errors.Is(err, ErrInvalidAction):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
