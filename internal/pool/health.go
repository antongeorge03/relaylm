package pool

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// CheckAll probes GET /health on every replica in parallel and waits for the results.
func (p *Pool) CheckAll(ctx context.Context, client *http.Client, timeout time.Duration) {
	var wg sync.WaitGroup
	for _, s := range p.Snapshot() {
		wg.Go(func() {
			ok := checkOne(ctx, client, s.URL, timeout)
			if ctx.Err() == nil && p.SetHealthy(s.ID, ok) {
				slog.Info("replica health changed", "replica", s.ID, "healthy", ok)
			}
		})
	}
	wg.Wait()
}

func checkOne(ctx context.Context, client *http.Client, url string, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// Watch repeats CheckAll until ctx ends.
func (p *Pool) Watch(ctx context.Context, client *http.Client, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.CheckAll(ctx, client, every)
		}
	}
}
