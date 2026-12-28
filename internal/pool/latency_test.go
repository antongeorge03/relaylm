package pool

import (
	"testing"
	"time"
)

func TestLatencyAwarePicksFasterServer(t *testing.T) {
	servers := []Candidate{
		{ID: "a", Inflight: 1, Latency: 250 * time.Millisecond},
		{ID: "b", Inflight: 0, Latency: 2500 * time.Millisecond},
	}
	p := &latencyAware{}
	for range 4 {
		if got := servers[p.Pick(servers)].ID; got != "a" {
			t.Fatalf("picked %s, want a", got)
		}
	}
	servers[0].Inflight = 20 // now a is so busy that b is the better choice
	if got := servers[p.Pick(servers)].ID; got != "b" {
		t.Fatalf("picked %s, want b", got)
	}
}

func TestLatencyIsMeasured(t *testing.T) {
	p, c := newPool(t, "latency_aware", 10, "a")
	finish := func(took time.Duration) {
		l := mustAcquire(t, p)
		c.t = c.t.Add(took)
		l.Done(Success)
	}
	finish(100 * time.Millisecond)
	finish(200 * time.Millisecond) // moves one fifth of the way to 200ms
	if got := p.find("a").latency; got != 120*time.Millisecond {
		t.Fatalf("latency = %v, want 120ms", got)
	}
}
