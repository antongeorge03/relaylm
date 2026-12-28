// Command loadgen sends chat requests at a fixed rate and reports latency.
//
// It is an open-loop generator: requests start on schedule even when earlier
// ones are still running, and latency is measured from the scheduled start. A
// generator that waits for answers would slow down with the server and hide the
// very delays it is meant to measure ("coordinated omission").
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

type result struct {
	ttft, total time.Duration
	problem     string // empty means success
}

type Report struct {
	Name        string         `json:"name,omitempty"`
	TargetRPS   int            `json:"target_rps"`
	Seconds     float64        `json:"seconds"`
	Sent        int            `json:"sent"`
	OK          int            `json:"ok"`
	Problems    map[string]int `json:"problems"`
	AchievedRPS float64        `json:"achieved_ok_rps"`
	TTFT        Percentiles    `json:"ttft_ms"`
	Total       Percentiles    `json:"total_ms"`
}

type Percentiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8088", "gateway (or model server) address")
	rps := flag.Int("rps", 100, "requests started per second")
	dur := flag.Duration("duration", 10*time.Second, "how long to send")
	stream := flag.Bool("stream", true, "ask for a streamed answer")
	model := flag.String("model", "demo", "model name")
	name := flag.String("name", "", "label for the report")
	flag.Parse()

	body, _ := json.Marshal(map[string]any{"model": *model, "stream": *stream,
		"messages": []any{map[string]string{"role": "user", "content": "Say something."}}})
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy, tr.MaxIdleConns, tr.MaxIdleConnsPerHost = nil, 0, 4096
	client := &http.Client{Transport: tr, Timeout: 60 * time.Second}
	key := os.Getenv("RELAYLM_KEY")

	n := int(dur.Seconds() * float64(*rps))
	results := make([]result, n)
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		at := start.Add(time.Duration(float64(i) / float64(*rps) * float64(time.Second)))
		time.Sleep(time.Until(at))
		wg.Go(func() { results[i] = one(client, *url, key, body, *stream, at) })
	}
	wg.Wait()

	rep := Report{Name: *name, TargetRPS: *rps, Sent: n, Problems: map[string]int{}, Seconds: time.Since(start).Seconds()}
	var ttft, total []time.Duration
	for _, r := range results {
		if r.problem != "" {
			rep.Problems[r.problem]++
			continue
		}
		rep.OK++
		ttft, total = append(ttft, r.ttft), append(total, r.total)
	}
	rep.AchievedRPS = float64(rep.OK) / rep.Seconds
	rep.TTFT, rep.Total = percentiles(ttft), percentiles(total)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(rep); err != nil {
		log.Fatal(err)
	}
}

func one(client *http.Client, url, key string, body []byte, stream bool, at time.Time) (r result) {
	req, err := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return result{problem: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := client.Do(req)
	if err != nil {
		return result{problem: "connection_error"}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, resp.Body)
		return result{problem: fmt.Sprintf("http_%d", resp.StatusCode)}
	}
	var all bytes.Buffer
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 && r.ttft == 0 {
			r.ttft = time.Since(at)
		}
		all.Write(buf[:n])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return result{problem: "broken_stream"}
		}
	}
	if stream && !bytes.Contains(all.Bytes(), []byte("data: [DONE]")) {
		return result{problem: "broken_stream"}
	}
	r.total = time.Since(at)
	return r
}

func percentiles(d []time.Duration) Percentiles {
	if len(d) == 0 {
		return Percentiles{}
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	at := func(q float64) float64 {
		return float64(d[int(q*float64(len(d)-1))].Microseconds()) / 1000
	}
	return Percentiles{at(.50), at(.95), at(.99)}
}
