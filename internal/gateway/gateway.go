// Package gateway is the public HTTP API: it authenticates, rate-limits, and
// relays chat requests to a replica, retrying on another one when that is safe.
package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/antongeorge03/relaylm/internal/config"
	"github.com/antongeorge03/relaylm/internal/pool"
	"github.com/antongeorge03/relaylm/internal/ratelimit"
	"github.com/antongeorge03/relaylm/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const maxAnswerBytes = 16 << 20 // cap on a buffered, non-streaming answer

var (
	errFirstByte = errors.New("replica took too long to start answering")
	errIdle      = errors.New("replica went silent mid-answer")
)

type Gateway struct {
	cfg     *config.Config
	pool    *pool.Pool
	limiter ratelimit.Limiter
	metrics *telemetry.Metrics
	client  *http.Client
	tenants map[[32]byte]config.Tenant // keyed by hash, so lookups leak no timing about keys
}

func New(cfg *config.Config, p *pool.Pool, l ratelimit.Limiter, m *telemetry.Metrics, client *http.Client) *Gateway {
	g := &Gateway{cfg: cfg, pool: p, limiter: l, metrics: m, client: client, tenants: map[[32]byte]config.Tenant{}}
	for _, t := range cfg.Tenants {
		g.tenants[sha256.Sum256([]byte(t.Key))] = t
	}
	return g
}

// NewClient returns an HTTP client tuned for many parallel calls to few hosts.
func NewClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil // replicas are internal
	t.MaxIdleConns = 0
	t.MaxIdleConnsPerHost = 1024 // the default of 2 would reconnect constantly
	t.DisableCompression = true
	return &http.Client{
		Transport:     t,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /readyz", g.ready)
	mux.Handle("GET /metrics", promhttp.HandlerFor(g.metrics.Registry, promhttp.HandlerOpts{}))
	return mux
}

func (g *Gateway) ready(w http.ResponseWriter, _ *http.Request) {
	for _, s := range g.pool.Snapshot() {
		if s.Healthy && !s.Draining {
			io.WriteString(w, "ready\n")
			return
		}
	}
	http.Error(w, "no healthy replica", http.StatusServiceUnavailable)
}

// call carries one client request through the gateway.
type call struct {
	id     string
	tenant string
	model  string
	stream bool
	body   []byte
	start  time.Time

	w         http.ResponseWriter
	rc        *http.ResponseController
	code      int // status sent to the client; 0 means nothing sent yet
	firstByte time.Duration
	attempts  int
	replica   string
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	c := &call{id: rand.Text(), tenant: "unknown", start: time.Now(), w: w, rc: http.NewResponseController(w)}
	w.Header().Set("X-Request-Id", c.id)
	// Write deadlines belong to the connection, so clear ours for its next request.
	defer c.rc.SetWriteDeadline(time.Time{})
	err := g.serve(c, r)

	code := c.code
	if code == 0 {
		code = 499 // nginx's convention for "client closed the request"
	}
	took := time.Since(c.start)
	stream := strconv.FormatBool(c.stream)
	g.metrics.Requests.WithLabelValues(c.tenant, strconv.Itoa(code)).Inc()
	if c.firstByte > 0 {
		g.metrics.Duration.WithLabelValues(stream).Observe(took.Seconds())
		g.metrics.FirstByte.WithLabelValues(stream).Observe(c.firstByte.Seconds())
	}
	level := slog.LevelDebug
	if err != nil {
		level = slog.LevelWarn
	}
	slog.Log(r.Context(), level, "request", "id", c.id, "tenant", c.tenant, "model", c.model, "stream", c.stream,
		"code", code, "replica", c.replica, "attempts", c.attempts, "took", took, "err", err)
}

func (g *Gateway) serve(c *call, r *http.Request) error {
	tenant, ok := g.authenticate(r)
	if !ok {
		c.w.Header().Set("WWW-Authenticate", "Bearer")
		return c.fail(http.StatusUnauthorized, "invalid_api_key", "missing or unknown API key")
	}
	c.tenant = tenant.Name

	allowed, wait, err := g.limiter.Allow(r.Context(), tenant.Name, ratelimit.Limit{Rate: tenant.Rate, Burst: tenant.Burst})
	if err != nil {
		// Fail open: a limiter outage should not take the whole API down.
		g.metrics.LimitErrs.Inc()
	} else if !allowed {
		g.metrics.Limited.WithLabelValues(tenant.Name).Inc()
		c.retryAfter(wait)
		return c.fail(http.StatusTooManyRequests, "rate_limit_exceeded", "rate limit exceeded")
	}

	c.body, err = io.ReadAll(http.MaxBytesReader(c.w, r.Body, g.cfg.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return c.fail(http.StatusRequestEntityTooLarge, "request_too_large", "request body is too large")
		}
		return c.fail(http.StatusBadRequest, "invalid_request", "could not read request body")
	}
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(c.body, &req); err != nil {
		return c.fail(http.StatusBadRequest, "invalid_request", "request body is not valid JSON")
	}
	c.model, c.stream = req.Model, req.Stream
	return g.relay(c, r.Context())
}

func (g *Gateway) authenticate(r *http.Request) (config.Tenant, bool) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return config.Tenant{}, false
	}
	t, ok := g.tenants[sha256.Sum256([]byte(key))]
	return t, ok
}

// relay tries replicas until one answers. The rule that keeps this safe: once a
// byte has reached the client we never retry, because a second replica would
// generate a different answer and the two halves would not match.
func (g *Gateway) relay(c *call, ctx context.Context) error {
	tried := map[string]bool{}
	var last error
	for c.attempts < g.cfg.MaxAttempts {
		lease, err := g.pool.Acquire(c.model, tried)
		if err != nil {
			if last != nil {
				break // report why the earlier attempts failed instead
			}
			return c.refuse(err)
		}
		c.attempts++
		c.replica = lease.ID
		tried[lease.ID] = true

		outcome, err := g.attempt(ctx, c, lease)
		lease.Done(outcome)
		g.metrics.Attempts.WithLabelValues(lease.ID, resultLabel(outcome, err)).Inc()
		if err == nil || c.code != 0 || ctx.Err() != nil {
			return err
		}
		last = err
		slog.Warn("attempt failed", "id", c.id, "replica", lease.ID, "attempt", c.attempts, "err", err)
	}
	c.fail(http.StatusBadGateway, "upstream_error", "the model servers could not answer this request")
	return last
}

func resultLabel(o pool.Outcome, err error) string {
	switch {
	case o == pool.Failure:
		return "failure"
	case err != nil:
		return "abandoned"
	}
	return "success"
}

// attempt sends the request to one replica. If it returns an error with c.code
// still 0, nothing reached the client and the caller may try elsewhere.
func (g *Gateway) attempt(parent context.Context, c *call, l *pool.Lease) (pool.Outcome, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	// One timer guards the whole attempt: first against a slow start, then,
	// re-armed after every chunk, against going silent.
	timer := time.AfterFunc(g.cfg.Timeouts.FirstByte, func() { cancel(errFirstByte) })
	defer func() { timer.Stop() }()

	// Decide whose fault an error is.
	blame := func(err error) (pool.Outcome, error) {
		if parent.Err() != nil {
			return pool.Neutral, fmt.Errorf("client went away: %w", parent.Err())
		}
		if ctx.Err() != nil {
			err = context.Cause(ctx) // which of our timers fired
		}
		return pool.Failure, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.URL+"/v1/chat/completions", bytes.NewReader(c.body))
	if err != nil {
		return pool.Neutral, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", c.id)
	resp, err := g.client.Do(req)
	if err != nil {
		return blame(err)
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode >= 500:
		return pool.Failure, fmt.Errorf("replica returned %d", resp.StatusCode)
	case resp.StatusCode == http.StatusTooManyRequests:
		return pool.Neutral, errors.New("replica is overloaded") // busy, not broken
	}

	if !c.stream || resp.StatusCode != http.StatusOK {
		// Buffer the whole answer first: if the replica dies halfway, we can
		// still retry because the client has seen nothing.
		answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
		if err != nil {
			return blame(err)
		}
		if len(answer) > maxAnswerBytes {
			return pool.Failure, errors.New("replica answer is too large")
		}
		c.begin(resp)
		return pool.Success, c.send(answer)
	}

	buf := make([]byte, 32<<10)
	sawDone := doneScanner{}
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if c.code == 0 {
				c.begin(resp)
			}
			sawDone.write(buf[:n])
			// Pause the clock while writing: a slow client is not the replica's fault.
			timer.Stop()
			if err := c.send(buf[:n]); err != nil {
				return pool.Neutral, fmt.Errorf("client went away: %w", err)
			}
			timer = time.AfterFunc(g.cfg.Timeouts.Idle, func() { cancel(errIdle) })
		}
		if readErr == nil {
			continue
		}
		if readErr == io.EOF && sawDone.found {
			return pool.Success, nil
		}
		if readErr == io.EOF {
			readErr = errors.New("replica ended the stream early")
		}
		outcome, err := blame(readErr)
		if c.code != 0 && outcome == pool.Failure {
			// Too late to retry. Tell the client plainly instead of letting a
			// cut-off answer look like a complete one.
			g.metrics.Broken.Inc()
			c.send([]byte("\n\ndata: " + errorJSON("stream_interrupted", "the model server failed mid-answer") + "\n\n"))
		}
		return outcome, err
	}
}

// doneScanner looks for the "[DONE]" marker that ends a well-formed stream,
// even when it is split across two reads.
type doneScanner struct {
	tail  []byte
	found bool
}

var doneMarker = []byte("data: [DONE]")

func (d *doneScanner) write(b []byte) {
	if d.found {
		return
	}
	d.tail = append(d.tail, b...)
	d.found = bytes.Contains(d.tail, doneMarker)
	if keep := len(doneMarker) - 1; len(d.tail) > keep {
		d.tail = append(d.tail[:0], d.tail[len(d.tail)-keep:]...)
	}
}

// begin sends the status line and headers. After this there are no retries.
func (c *call) begin(resp *http.Response) {
	c.firstByte = time.Since(c.start)
	h := c.w.Header()
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		h.Set("Content-Type", ct)
	}
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Relaylm-Replica", c.replica)
	h.Set("X-Relaylm-Attempts", strconv.Itoa(c.attempts))
	c.code = resp.StatusCode
	c.w.WriteHeader(c.code)
}

// send writes and flushes immediately; without the flush, tokens would sit in a buffer.
func (c *call) send(b []byte) error {
	c.rc.SetWriteDeadline(time.Now().Add(10 * time.Second)) // drop clients that stop reading
	if _, err := c.w.Write(b); err != nil {
		return err
	}
	return c.rc.Flush()
}

func (c *call) refuse(err error) error {
	switch {
	case errors.Is(err, pool.ErrUnknownModel):
		return c.fail(http.StatusNotFound, "model_not_found", "no such model")
	case errors.Is(err, pool.ErrSaturated):
		c.retryAfter(time.Second)
		return c.fail(http.StatusServiceUnavailable, "overloaded", "all model servers are busy")
	default:
		c.retryAfter(time.Second)
		return c.fail(http.StatusServiceUnavailable, "unavailable", "no model server is available")
	}
}

func (c *call) retryAfter(d time.Duration) {
	c.w.Header().Set("Retry-After", strconv.Itoa(int(math.Max(1, math.Ceil(d.Seconds())))))
}

func (c *call) fail(code int, kind, msg string) error {
	c.code = code
	c.rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	c.w.Header().Set("Content-Type", "application/json")
	c.w.WriteHeader(code)
	io.WriteString(c.w, errorJSON(kind, msg)+"\n")
	return errors.New(msg)
}

func errorJSON(kind, msg string) string {
	b, _ := json.Marshal(map[string]any{"error": map[string]string{"type": kind, "message": msg}})
	return string(b)
}
