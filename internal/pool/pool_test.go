package pool

import (
	"errors"
	"sync"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newPool(t *testing.T, policy string, max int, ids ...string) (*Pool, *clock) {
	t.Helper()
	pol, err := NewPolicy(policy)
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{time.Unix(1000, 0)}
	p := New(Options{Policy: pol, BreakerFailures: 2, BreakerCooldown: time.Second, Now: c.now})
	for _, id := range ids {
		p.Add(id, "http://"+id, "m", max)
		p.SetHealthy(id, true)
	}
	return p, c
}

func mustAcquire(t *testing.T, p *Pool) *Lease {
	t.Helper()
	l, err := p.Acquire("m", nil)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestAcquireErrors(t *testing.T) {
	p, _ := newPool(t, "least_loaded", 1, "a")
	if _, err := p.Acquire("other", nil); !errors.Is(err, ErrUnknownModel) {
		t.Errorf("unknown model: got %v", err)
	}
	l := mustAcquire(t, p)
	if _, err := p.Acquire("m", nil); !errors.Is(err, ErrSaturated) {
		t.Errorf("full: got %v", err)
	}
	l.Done(Success)
	l.Done(Success) // a second Done must not free a second slot
	if n := p.Snapshot()[0].Inflight; n != 0 {
		t.Errorf("inflight = %d, want 0", n)
	}
	p.SetHealthy("a", false)
	if _, err := p.Acquire("m", nil); !errors.Is(err, ErrUnavailable) {
		t.Errorf("unhealthy: got %v", err)
	}
}

func TestLeastLoadedAvoidsBusyReplica(t *testing.T) {
	p, _ := newPool(t, "least_loaded", 10, "a", "b")
	first := mustAcquire(t, p)
	for range 5 {
		l := mustAcquire(t, p)
		if l.ID == first.ID {
			t.Fatalf("picked busy replica %s", l.ID)
		}
		l.Done(Success)
	}
}

func TestRoundRobinSharesEvenly(t *testing.T) {
	p, _ := newPool(t, "round_robin", 100, "a", "b", "c")
	got := map[string]int{}
	for range 9 {
		got[mustAcquire(t, p).ID]++
	}
	for id, n := range got {
		if n != 3 {
			t.Errorf("%s got %d requests, want 3", id, n)
		}
	}
}

func TestDrainingGetsNoNewTraffic(t *testing.T) {
	p, _ := newPool(t, "least_loaded", 10, "a", "b")
	if _, err := p.SetDraining("a", true); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if l := mustAcquire(t, p); l.ID == "a" {
			t.Fatal("draining replica was picked")
		}
	}
}

func TestBreakerOpensProbesAndCloses(t *testing.T) {
	p, c := newPool(t, "least_loaded", 10, "a")
	old := []*Lease{mustAcquire(t, p), mustAcquire(t, p)} // still running when the breaker opens
	mustAcquire(t, p).Done(Failure)
	mustAcquire(t, p).Done(Failure)
	if _, err := p.Acquire("m", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("breaker should be open, got %v", err)
	}
	// The old requests now fail, just before the one-second cooldown ends. That
	// is old news and must not restart the cooldown.
	c.t = c.t.Add(900 * time.Millisecond)
	for _, l := range old {
		l.Done(Failure)
	}

	c.t = c.t.Add(200 * time.Millisecond)
	probe := mustAcquire(t, p)
	if _, err := p.Acquire("m", nil); err == nil {
		t.Fatal("only one probe may run at a time")
	}
	probe.Done(Failure)
	if _, err := p.Acquire("m", nil); err == nil {
		t.Fatal("a failed probe must reopen the breaker")
	}

	c.t = c.t.Add(2 * time.Second)
	mustAcquire(t, p).Done(Neutral) // e.g. the client hung up
	mustAcquire(t, p).Done(Success)
	if got := p.Snapshot()[0].Breaker; got != "closed" {
		t.Fatalf("breaker = %s, want closed", got)
	}
}

func TestCapacityHoldsUnderConcurrency(t *testing.T) {
	const max = 5
	p, _ := newPool(t, "least_loaded", max, "a", "b")
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			l, err := p.Acquire("m", nil)
			if err != nil {
				return
			}
			for _, s := range p.Snapshot() {
				if s.Inflight > max {
					t.Errorf("%s runs %d requests, limit is %d", s.ID, s.Inflight, max)
				}
			}
			l.Done(Success)
		})
	}
	wg.Wait()
	for _, s := range p.Snapshot() {
		if s.Inflight != 0 {
			t.Errorf("%s leaked %d slots", s.ID, s.Inflight)
		}
	}
}
