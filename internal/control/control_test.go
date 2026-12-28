package control

import (
	"context"
	"net"
	"testing"

	"github.com/antongeorge03/relaylm/internal/pool"
	pb "github.com/antongeorge03/relaylm/proto/control/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestDrainOverGRPC(t *testing.T) {
	pol, _ := pool.NewPolicy("least_loaded")
	p := pool.New(pool.Options{Policy: pol, BreakerFailures: 1})
	p.Add("r1", "http://r1", "m", 4)
	p.SetHealthy("r1", true)

	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer()
	pb.RegisterControlServer(srv, &Server{Pool: p})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///x", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewControlClient(conn)

	resp, err := c.SetDraining(t.Context(), &pb.SetDrainingRequest{ReplicaId: "r1", Draining: true})
	if err != nil || !resp.Replica.Draining {
		t.Fatalf("drain: %v %v", resp, err)
	}
	if _, err := p.Acquire("m", nil); err == nil {
		t.Error("a drained replica still takes traffic")
	}
	list, err := c.ListReplicas(t.Context(), &pb.ListReplicasRequest{})
	if err != nil || len(list.Replicas) != 1 || !list.Replicas[0].Healthy {
		t.Errorf("list: %v %v", list, err)
	}
	_, err = c.SetDraining(t.Context(), &pb.SetDrainingRequest{ReplicaId: "nope"})
	if status.Code(err) != codes.NotFound {
		t.Errorf("unknown replica: got %v, want NotFound", err)
	}
}
