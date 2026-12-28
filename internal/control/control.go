// Package control implements the gRPC operator API.
package control

import (
	"context"
	"errors"

	"github.com/antongeorge03/relaylm/internal/pool"
	pb "github.com/antongeorge03/relaylm/proto/control/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedControlServer
	Pool *pool.Pool
}

func (s *Server) ListReplicas(context.Context, *pb.ListReplicasRequest) (*pb.ListReplicasResponse, error) {
	out := &pb.ListReplicasResponse{}
	for _, r := range s.Pool.Snapshot() {
		out.Replicas = append(out.Replicas, toProto(r))
	}
	return out, nil
}

func (s *Server) SetDraining(_ context.Context, req *pb.SetDrainingRequest) (*pb.SetDrainingResponse, error) {
	r, err := s.Pool.SetDraining(req.GetReplicaId(), req.GetDraining())
	if errors.Is(err, pool.ErrNoReplica) {
		return nil, status.Errorf(codes.NotFound, "no replica named %q", req.GetReplicaId())
	}
	return &pb.SetDrainingResponse{Replica: toProto(r)}, err
}

func toProto(r pool.Status) *pb.Replica {
	return &pb.Replica{
		Id: r.ID, Url: r.URL, Model: r.Model,
		Inflight: int32(r.Inflight), MaxInflight: int32(r.MaxInflight),
		Healthy: r.Healthy, Draining: r.Draining, Breaker: r.Breaker,
	}
}
