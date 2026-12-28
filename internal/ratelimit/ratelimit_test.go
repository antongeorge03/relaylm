package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// Both limiters must behave the same, so they share one test.
func TestLimiters(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)

	now := start
	mem := NewMemory()
	mem.now = func() time.Time { return now }

	srv := miniredis.RunT(t)
	srv.SetTime(start)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer rdb.Close()

	for name, tc := range map[string]struct {
		l     Limiter
		setTo func(time.Time)
	}{
		"memory": {mem, func(t time.Time) { now = t }},
		"redis":  {NewRedis(rdb), srv.SetTime},
	} {
		t.Run(name, func(t *testing.T) {
			lim := Limit{Rate: 2, Burst: 3}
			allow := func(key string) (bool, time.Duration) {
				t.Helper()
				ok, wait, err := tc.l.Allow(context.Background(), key, lim)
				if err != nil {
					t.Fatal(err)
				}
				return ok, wait
			}
			for i := range 3 {
				if ok, _ := allow("a"); !ok {
					t.Fatalf("request %d of the burst was refused", i+1)
				}
			}
			ok, wait := allow("a")
			if ok || wait != 500*time.Millisecond {
				t.Fatalf("4th request: ok=%v wait=%v, want refused with 500ms", ok, wait)
			}
			if ok, _ := allow("b"); !ok {
				t.Fatal("tenants must not share a bucket")
			}
			tc.setTo(start.Add(500 * time.Millisecond))
			if ok, _ := allow("a"); !ok {
				t.Fatal("one token should be back after 500ms")
			}
			if ok, _ := allow("a"); ok {
				t.Fatal("only one token should be back")
			}
		})
	}
}
