package pool

import (
	"fmt"
	"math"
	"time"
)

// Candidate is what a policy may look at when choosing.
type Candidate struct {
	ID       string
	Inflight int
	Latency  time.Duration // recent answer time; 0 means not measured yet
}

// Policy picks one index from a non-empty list. The pool calls it while holding
// its lock, so implementations need no locking but must be quick.
//
// Cache-aware routing (weeks 3-4) will be a third implementation of this.
type Policy interface {
	Pick([]Candidate) int
}

func NewPolicy(name string) (Policy, error) {
	switch name {
	case "round_robin":
		return &roundRobin{}, nil
	case "least_loaded":
		return &leastLoaded{}, nil
	case "latency_aware":
		return &latencyAware{}, nil
	}
	return nil, fmt.Errorf("unknown policy %q", name)
}

type roundRobin struct{ next int }

func (r *roundRobin) Pick(c []Candidate) int {
	i := r.next % len(c)
	r.next++
	return i
}

// leastLoaded picks the replica with the fewest running requests. It starts
// scanning at a different place each time so that ties are shared out.
type leastLoaded struct{ start int }

func (l *leastLoaded) Pick(c []Candidate) int {
	l.start++
	best := l.start % len(c)
	for k := 1; k < len(c); k++ {
		if i := (l.start + k) % len(c); c[i].Inflight < c[best].Inflight {
			best = i
		}
	}
	return best
}

type latencyAware struct{ start int }

func (l *latencyAware) Pick(c []Candidate) int {
	l.start++
	best := l.start % len(c)
	for k := 1; k < len(c); k++ {
		if i := (l.start + k) % len(c); score(c[i]) < score(c[best]) {
			best = i
		}
	}
	return best
}

func score(c Candidate) time.Duration {
	if c.Latency == 0 && c.Inflight > 0 {
		return math.MaxInt64 // not measured yet: wait for its first answer
	}
	return c.Latency * time.Duration(c.Inflight+1)
}
