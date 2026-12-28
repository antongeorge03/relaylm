package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/antongeorge03/relaylm/internal/config"
	"github.com/antongeorge03/relaylm/internal/fakellm"
	"github.com/antongeorge03/relaylm/internal/pool"
	"github.com/antongeorge03/relaylm/internal/ratelimit"
	"github.com/antongeorge03/relaylm/internal/telemetry"
)

// These tests run the real gateway against fake model servers over real HTTP.

type rig struct {
	t     *testing.T
	url   string
	pool  *pool.Pool
	fakes []*fakellm.Server
}

func newRig(t *testing.T, replicas int, tweak func(*config.Config), limiter ratelimit.Limiter) *rig {
	t.Helper()
	cfg := &config.Config{
		MaxAttempts: 3, MaxBodyBytes: 1 << 16,
		Timeouts: config.Timeouts{FirstByte: 200 * time.Millisecond, Idle: 200 * time.Millisecond},
		Breaker:  config.Breaker{Failures: 3, Cooldown: 100 * time.Millisecond},
		Tenants:  []config.Tenant{{Name: "demo", Key: "k", Rate: 1000, Burst: 1000}},
	}
	if tweak != nil {
		tweak(cfg)
	}
	if limiter == nil {
		limiter = ratelimit.NewMemory()
	}
	// Round robin always starts at replica 0, which makes failures predictable.
	pol, _ := pool.NewPolicy("round_robin")
	r := &rig{t: t, pool: pool.New(pool.Options{Policy: pol, BreakerFailures: cfg.Breaker.Failures, BreakerCooldown: cfg.Breaker.Cooldown})}
	for i := range replicas {
		f := &fakellm.Server{Tokens: 6, TTFT: time.Millisecond, Gap: time.Millisecond}
		ts := httptest.NewServer(f.Handler())
		t.Cleanup(ts.Close)
		id := string(rune('a' + i))
		r.pool.Add(id, ts.URL, "m", 4)
		r.pool.SetHealthy(id, true)
		r.fakes = append(r.fakes, f)
	}
	ts := httptest.NewServer(New(cfg, r.pool, limiter, telemetry.New(r.pool), NewClient()).Handler())
	t.Cleanup(ts.Close)
	r.url = ts.URL
	return r
}

func (r *rig) post(ctx context.Context, body string) (*http.Response, string, error) {
	req, _ := http.NewRequestWithContext(ctx, "POST", r.url+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer k")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp, string(b), err
}

func (r *rig) want(body string, code int, contains string) *http.Response {
	r.t.Helper()
	resp, got, err := r.post(r.t.Context(), body)
	if err != nil {
		r.t.Fatal(err)
	}
	if resp.StatusCode != code || !strings.Contains(got, contains) {
		r.t.Fatalf("got %d %q, want %d containing %q", resp.StatusCode, got, code, contains)
	}
	return resp
}

// idle fails the test unless every slot is given back.
func (r *rig) idle() {
	r.t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		busy := 0
		for _, s := range r.pool.Snapshot() {
			busy += s.Inflight
		}
		if busy == 0 {
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("%d slots were never released", busy)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

const (
	streamed = `{"model":"m","stream":true}`
	buffered = `{"model":"m"}`
)

func TestAnswersPassThrough(t *testing.T) {
	r := newRig(t, 1, nil, nil)
	r.want(buffered, 200, "token token")
	resp := r.want(streamed, 200, "data: [DONE]")
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Errorf("content type %q", ct)
	}
	r.idle()
}

func TestTokensAreNotHeldBack(t *testing.T) {
	r := newRig(t, 1, func(c *config.Config) { c.Timeouts.Idle = 5 * time.Second }, nil)
	r.fakes[0].Gap = 300 * time.Millisecond
	req, _ := http.NewRequest("POST", r.url+"/v1/chat/completions", strings.NewReader(streamed))
	req.Header.Set("Authorization", "Bearer k")
	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := resp.Body.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 250*time.Millisecond {
		t.Errorf("first token took %v: the gateway is buffering", d)
	}
}

func TestRejections(t *testing.T) {
	r := newRig(t, 1, nil, nil)
	r.want(`{"model":"nope"}`, 404, "model_not_found")
	r.want(`{`, 400, "invalid_request")
	r.want(`{"model":"`+strings.Repeat("x", 1<<17)+`"}`, 413, "request_too_large")
	resp, err := http.Post(r.url+"/v1/chat/completions", "application/json", strings.NewReader(buffered))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Errorf("no API key: got %d", resp.StatusCode)
	}
	if n := r.fakes[0].Served.Load(); n != 0 {
		t.Errorf("%d rejected requests reached a replica", n)
	}
}

func TestRetriesOnAnotherReplica(t *testing.T) {
	for _, tc := range []struct {
		mode fakellm.Mode
		body string
	}{
		{fakellm.Error, streamed}, {fakellm.Error, buffered},
		{fakellm.Hang, streamed}, {fakellm.Hang, buffered},
		{fakellm.Cut, buffered}, // cut mid-answer, but the client has seen nothing
	} {
		t.Run(string(tc.mode)+" "+tc.body, func(t *testing.T) {
			r := newRig(t, 2, nil, nil)
			r.fakes[0].SetMode(tc.mode)
			resp := r.want(tc.body, 200, "")
			if a, id := resp.Header.Get("X-Relaylm-Attempts"), resp.Header.Get("X-Relaylm-Replica"); a != "2" || id != "b" {
				t.Errorf("attempts=%s replica=%s, want 2 and b", a, id)
			}
			r.idle()
		})
	}
}

func TestNeverRetriesAfterFirstToken(t *testing.T) {
	r := newRig(t, 2, nil, nil)
	r.fakes[0].SetMode(fakellm.Cut)
	_, got, err := r.post(t.Context(), streamed)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "stream_interrupted") || strings.Contains(got, "[DONE]") {
		t.Errorf("client was not told that the answer is incomplete: %q", got)
	}
	if n := r.fakes[1].Served.Load(); n != 0 {
		t.Error("retried after tokens were sent")
	}
	r.idle()
}

func TestAllReplicasFailing(t *testing.T) {
	r := newRig(t, 2, nil, nil)
	for _, f := range r.fakes {
		f.SetMode(fakellm.Error)
	}
	r.want(streamed, 502, "upstream_error")
	r.idle()
}

func TestBreakerStopsTrafficThenRecovers(t *testing.T) {
	r := newRig(t, 1, nil, nil)
	r.fakes[0].SetMode(fakellm.Error)
	for range 3 {
		r.want(buffered, 502, "")
	}
	r.want(buffered, 503, "unavailable")
	if n := r.fakes[0].Served.Load(); n != 3 {
		t.Errorf("replica saw %d requests, want 3: the breaker did not open", n)
	}
	r.fakes[0].SetMode(fakellm.OK)
	time.Sleep(150 * time.Millisecond)
	r.want(buffered, 200, "token")
}

func TestClientHangupFreesSlotWithoutBlame(t *testing.T) {
	r := newRig(t, 1, func(c *config.Config) { c.Timeouts.FirstByte = 10 * time.Second; c.Breaker.Failures = 1 }, nil)
	r.fakes[0].SetMode(fakellm.Hang)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, _, err := r.post(ctx, streamed); err == nil {
		t.Fatal("expected the client to give up")
	}
	r.idle()
	if b := r.pool.Snapshot()[0].Breaker; b != "closed" {
		t.Errorf("breaker = %s: the replica was blamed for the client leaving", b)
	}
}

func TestShedsLoadWhenFull(t *testing.T) {
	r := newRig(t, 1, nil, nil) // 4 slots
	r.fakes[0].TTFT = 100 * time.Millisecond
	var mu sync.Mutex
	codes := map[int]int{}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			resp, _, err := r.post(t.Context(), buffered)
			if err != nil {
				t.Error(err)
				return
			}
			if resp.StatusCode == 503 && resp.Header.Get("Retry-After") == "" {
				t.Error("503 without Retry-After")
			}
			mu.Lock()
			codes[resp.StatusCode]++
			mu.Unlock()
		})
	}
	wg.Wait()
	if codes[200] < 4 || codes[503] == 0 || codes[200]+codes[503] != 12 {
		t.Errorf("status codes %v", codes)
	}
	r.idle()
}

func TestRateLimit(t *testing.T) {
	r := newRig(t, 1, func(c *config.Config) { c.Tenants[0].Rate, c.Tenants[0].Burst = 0.1, 2 }, nil)
	r.want(buffered, 200, "")
	r.want(buffered, 200, "")
	if resp := r.want(buffered, 429, "rate_limit_exceeded"); resp.Header.Get("Retry-After") == "" {
		t.Error("429 without Retry-After")
	}
}

type brokenLimiter struct{}

func (brokenLimiter) Allow(context.Context, string, ratelimit.Limit) (bool, time.Duration, error) {
	return false, 0, errors.New("redis is down")
}

func TestLimiterOutageLetsRequestsThrough(t *testing.T) {
	newRig(t, 1, nil, brokenLimiter{}).want(buffered, 200, "token")
}

func TestDoneMarkerSplitAcrossReads(t *testing.T) {
	var d doneScanner
	for _, part := range []string{"data: x\n\nda", "ta: [DO", "NE]\n\n"} {
		d.write([]byte(part))
	}
	if !d.found {
		t.Error("marker split across reads was missed")
	}
}
