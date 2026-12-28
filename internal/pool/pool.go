// Package pool tracks the model servers ("replicas") and decides which one
// serves each request. It owns load counts, health, draining and the circuit
// breaker, all guarded by a single mutex.
package pool

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrUnknownModel = errors.New("no replica serves this model")
	ErrUnavailable  = errors.New("no healthy replica is available")
	ErrSaturated    = errors.New("every healthy replica is at capacity")
	ErrNoReplica    = errors.New("no such replica")
)

// Outcome is what a finished request says about the replica that served it.
type Outcome int

const (
	Success Outcome = iota // the replica answered properly
	Failure                // the replica broke: count it against the breaker
	Neutral                // says nothing, e.g. the client hung up
)

type breakerState int

const (
	closed   breakerState = iota // normal
	open                         // cut off until openUntil
	halfOpen                     // one probe request is testing it
)

func (s breakerState) String() string { return [...]string{"closed", "open", "half_open"}[s] }

type replica struct {
	id, url, model string
	max            int

	inflight  int
	healthy   bool
	draining  bool
	breaker   breakerState
	fails     int // consecutive failures while closed
	openUntil time.Time
	latency   time.Duration // moving average of successful answers
}

// Status is a read-only copy of a replica's state.
type Status struct {
	ID, URL, Model        string
	Inflight, MaxInflight int
	Healthy, Draining     bool
	Breaker               string
}

type Options struct {
	Policy          Policy
	BreakerFailures int
	BreakerCooldown time.Duration
	Now             func() time.Time // replaced in tests
}

type Pool struct {
	mu       sync.Mutex
	replicas []*replica
	opt      Options
}

func New(opt Options) *Pool {
	if opt.Now == nil {
		opt.Now = time.Now
	}
	return &Pool{opt: opt}
}

// Add registers a replica. It gets no traffic until SetHealthy reports it up.
func (p *Pool) Add(id, url, model string, maxInflight int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.replicas = append(p.replicas, &replica{id: id, url: url, model: model, max: maxInflight})
}

// Lease is permission to send one request to one replica. Done must be called
// exactly when the request ends; extra calls are ignored.
type Lease struct {
	ID, URL string
	pool    *Pool
	r       *replica
	probe   bool
	start   time.Time
	once    sync.Once
}

// Acquire picks a replica for model, skipping the IDs in tried, and reserves a
// slot on it. Choosing and reserving happen under one lock, so two requests can
// never both take the last slot.
func (p *Pool) Acquire(model string, tried map[string]bool) (*Lease, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.opt.Now()
	known, full := false, false
	var ready []*replica
	var loads []Candidate
	for _, r := range p.replicas {
		if r.model != model {
			continue
		}
		known = true
		if tried[r.id] || !r.healthy || r.draining || r.breaker == halfOpen {
			continue
		}
		if r.breaker == open && now.Before(r.openUntil) {
			continue
		}
		if r.inflight >= r.max {
			full = true
			continue
		}
		ready = append(ready, r)
		loads = append(loads, Candidate{ID: r.id, Inflight: r.inflight, Latency: r.latency})
	}
	switch {
	case !known:
		return nil, ErrUnknownModel
	case len(ready) == 0 && full:
		return nil, ErrSaturated
	case len(ready) == 0:
		return nil, ErrUnavailable
	}

	r := ready[p.opt.Policy.Pick(loads)]
	l := &Lease{ID: r.id, URL: r.url, pool: p, r: r, start: now}
	if r.breaker == open { // cooldown is over: this request is the probe
		r.breaker = halfOpen
		l.probe = true
	}
	r.inflight++
	return l, nil
}

// Done releases the slot and feeds the outcome to the circuit breaker.
func (l *Lease) Done(o Outcome) {
	l.once.Do(func() {
		p, r := l.pool, l.r
		p.mu.Lock()
		defer p.mu.Unlock()
		r.inflight--
		if o == Success {
			took := p.opt.Now().Sub(l.start)
			if r.latency == 0 {
				r.latency = took
			} else {
				r.latency = (r.latency*4 + took) / 5
			}
		}

		if l.probe {
			switch o {
			case Success:
				r.breaker, r.fails = closed, 0
			case Failure:
				p.trip(r)
			case Neutral: // learned nothing: let the next request probe
				r.breaker = open
			}
			return
		}
		// Requests that began before the breaker opened must not change it now.
		if r.breaker != closed {
			return
		}
		switch o {
		case Success:
			r.fails = 0
		case Failure:
			if r.fails++; r.fails >= p.opt.BreakerFailures {
				p.trip(r)
			}
		}
	})
}

func (p *Pool) trip(r *replica) {
	r.breaker = open
	r.fails = 0
	r.openUntil = p.opt.Now().Add(p.opt.BreakerCooldown)
}

// SetHealthy records a health-check result and reports whether it changed.
func (p *Pool) SetHealthy(id string, ok bool) (changed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r := p.find(id); r != nil && r.healthy != ok {
		r.healthy = ok
		return true
	}
	return false
}

// SetDraining stops or resumes new traffic to a replica.
func (p *Pool) SetDraining(id string, draining bool) (Status, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.find(id)
	if r == nil {
		return Status{}, ErrNoReplica
	}
	r.draining = draining
	return r.status(), nil
}

func (p *Pool) Snapshot() []Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Status, len(p.replicas))
	for i, r := range p.replicas {
		out[i] = r.status()
	}
	return out
}

func (p *Pool) find(id string) *replica {
	for _, r := range p.replicas {
		if r.id == id {
			return r
		}
	}
	return nil
}

func (r *replica) status() Status {
	return Status{r.id, r.url, r.model, r.inflight, r.max, r.healthy, r.draining, r.breaker.String()}
}
