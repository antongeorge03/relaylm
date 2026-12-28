// Package fakellm imitates an OpenAI-compatible model server such as vLLM. It
// costs nothing to run and can be told to break, which real servers cannot.
package fakellm

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

type Mode string

const (
	OK    Mode = "ok"
	Error Mode = "error" // answer 500
	Hang  Mode = "hang"  // accept the request and never answer
	Cut   Mode = "cut"   // drop the connection halfway through the answer
)

type Server struct {
	Name   string
	TTFT   time.Duration // delay before the first token
	Gap    time.Duration // delay between tokens
	Tokens int

	Served atomic.Int64
	mode   atomic.Value
}

func (s *Server) SetMode(m Mode) { s.mode.Store(m) }

func (s *Server) current() Mode {
	if m, ok := s.mode.Load().(Mode); ok {
		return m
	}
	return OK
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("POST /v1/chat/completions", s.chat)
	mux.HandleFunc("POST /admin/mode/{mode}", func(w http.ResponseWriter, r *http.Request) {
		switch m := Mode(r.PathValue("mode")); m {
		case OK, Error, Hang, Cut:
			s.SetMode(m)
		default:
			http.Error(w, "mode must be ok, error, hang or cut", http.StatusBadRequest)
		}
	})
	return mux
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	s.Served.Add(1)
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":{"message":"bad json"}}`, http.StatusBadRequest)
		return
	}
	mode := s.current()
	switch mode {
	case Error:
		http.Error(w, "simulated failure", http.StatusInternalServerError)
		return
	case Hang:
		<-r.Context().Done()
		return
	}
	pause := func(d time.Duration) bool {
		if d <= 0 {
			return r.Context().Err() == nil
		}
		select {
		case <-time.After(d):
			return true
		case <-r.Context().Done():
			return false
		}
	}

	if !req.Stream {
		if !pause(s.TTFT + time.Duration(s.Tokens)*s.Gap) {
			return
		}
		if mode == Cut {
			w.Header().Set("Content-Length", "1000")
			io.WriteString(w, `{"choices":`)
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"object": "chat.completion", "model": req.Model,
			"choices": []any{map[string]any{"index": 0, "finish_reason": "stop",
				"message": map[string]string{"role": "assistant", "content": strings.Repeat("token ", s.Tokens)}}},
			"usage": map[string]int{"completion_tokens": s.Tokens},
		})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	rc := http.NewResponseController(w)
	rc.Flush() // like vLLM, headers go out before the first token
	if !pause(s.TTFT) {
		return
	}
	for i := range s.Tokens {
		if i > 0 && !pause(s.Gap) {
			return
		}
		if mode == Cut && i == s.Tokens/2 {
			panic(http.ErrAbortHandler) // net/http drops the connection
		}
		fmt.Fprintf(w, "data: {\"object\":\"chat.completion.chunk\",\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"t%d \"}}]}\n\n", req.Model, i)
		rc.Flush()
	}
	io.WriteString(w, "data: [DONE]\n\n")
}
