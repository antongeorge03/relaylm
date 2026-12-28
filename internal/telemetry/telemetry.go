// Package telemetry defines the Prometheus metrics the gateway exports.
package telemetry

import (
	"github.com/antongeorge03/relaylm/internal/pool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Metrics struct {
	Registry  *prometheus.Registry
	Requests  *prometheus.CounterVec   // tenant, code
	Duration  *prometheus.HistogramVec // stream
	FirstByte *prometheus.HistogramVec // stream
	Attempts  *prometheus.CounterVec   // replica, result
	Limited   *prometheus.CounterVec   // tenant
	LimitErrs prometheus.Counter
	Broken    prometheus.Counter
}

var buckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}

func New(p *pool.Pool) *Metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: "relaylm_" + name, Help: help}, labels)
	}
	hist := func(name, help string) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "relaylm_" + name, Help: help, Buckets: buckets}, []string{"stream"})
	}
	m := &Metrics{
		Registry:  prometheus.NewRegistry(),
		Requests:  counter("requests_total", "Requests answered, by tenant and HTTP status.", "tenant", "code"),
		Duration:  hist("request_duration_seconds", "Time from request received to last byte sent."),
		FirstByte: hist("first_byte_seconds", "Time from request received to first byte of the answer."),
		Attempts:  counter("upstream_attempts_total", "Tries sent to each replica, by result.", "replica", "result"),
		Limited:   counter("rate_limited_total", "Requests refused by the rate limiter.", "tenant"),
		LimitErrs: prometheus.NewCounter(prometheus.CounterOpts{Name: "relaylm_rate_limiter_errors_total", Help: "Limiter failures (requests were let through)."}),
		Broken:    prometheus.NewCounter(prometheus.CounterOpts{Name: "relaylm_broken_streams_total", Help: "Streams cut off after the first token."}),
	}
	m.Registry.MustRegister(m.Requests, m.Duration, m.FirstByte, m.Attempts, m.Limited, m.LimitErrs, m.Broken,
		poolCollector{p}, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// poolCollector reads the pool when Prometheus scrapes, so the gauges can never
// drift from the real state.
type poolCollector struct{ p *pool.Pool }

var (
	inflightDesc  = prometheus.NewDesc("relaylm_replica_inflight", "Requests running on a replica.", []string{"replica"}, nil)
	availableDesc = prometheus.NewDesc("relaylm_replica_available", "1 when a replica can take normal traffic.", []string{"replica"}, nil)
)

func (c poolCollector) Describe(ch chan<- *prometheus.Desc) { ch <- inflightDesc; ch <- availableDesc }

func (c poolCollector) Collect(ch chan<- prometheus.Metric) {
	for _, s := range c.p.Snapshot() {
		up := 0.0
		if s.Healthy && !s.Draining && s.Breaker == "closed" {
			up = 1
		}
		ch <- prometheus.MustNewConstMetric(inflightDesc, prometheus.GaugeValue, float64(s.Inflight), s.ID)
		ch <- prometheus.MustNewConstMetric(availableDesc, prometheus.GaugeValue, up, s.ID)
	}
}
