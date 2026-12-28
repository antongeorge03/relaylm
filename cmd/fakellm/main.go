// Command fakellm runs one pretend model server.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/antongeorge03/relaylm/internal/fakellm"
)

func main() {
	addr := flag.String("addr", ":8001", "listen address")
	s := &fakellm.Server{}
	flag.StringVar(&s.Name, "name", "fake", "name used in logs")
	flag.DurationVar(&s.TTFT, "ttft", 50*time.Millisecond, "delay before the first token")
	flag.DurationVar(&s.Gap, "gap", 10*time.Millisecond, "delay between tokens")
	flag.IntVar(&s.Tokens, "tokens", 20, "tokens per answer")
	flag.Parse()
	log.Printf("%s listening on %s (ttft=%s gap=%s tokens=%d)", s.Name, *addr, s.TTFT, s.Gap, s.Tokens)
	log.Fatal(http.ListenAndServe(*addr, s.Handler()))
}
