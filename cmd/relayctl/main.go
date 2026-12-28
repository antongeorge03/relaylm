// Command relayctl talks to a running gateway over gRPC.
//
//	relayctl list
//	relayctl drain r1
//	relayctl resume r1
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"text/tabwriter"
	"time"

	pb "github.com/antongeorge03/relaylm/proto/control/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	log.SetFlags(0)
	addr := flag.String("addr", "127.0.0.1:9090", "gateway control address")
	flag.Parse()
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewControlClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var rows []*pb.Replica
	switch cmd := flag.Arg(0); {
	case cmd == "list" && flag.NArg() == 1:
		resp, err := c.ListReplicas(ctx, &pb.ListReplicasRequest{})
		if err != nil {
			log.Fatal(err)
		}
		rows = resp.Replicas
	case (cmd == "drain" || cmd == "resume") && flag.NArg() == 2:
		resp, err := c.SetDraining(ctx, &pb.SetDrainingRequest{ReplicaId: flag.Arg(1), Draining: cmd == "drain"})
		if err != nil {
			log.Fatal(err)
		}
		rows = append(rows, resp.Replica)
	default:
		log.Fatal("usage: relayctl [-addr host:port] list | drain ID | resume ID")
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tMODEL\tRUNNING\tHEALTHY\tDRAINING\tBREAKER")
	for _, r := range rows {
		fmt.Fprintf(w, "%s\t%s\t%d/%d\t%t\t%t\t%s\n", r.Id, r.Model, r.Inflight, r.MaxInflight, r.Healthy, r.Draining, r.Breaker)
	}
	w.Flush()
}
