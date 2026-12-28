# RelayLM

A gateway that sits in front of several LLM servers and gives apps one reliable, OpenAI-compatible address. Written in Go.

**Status:** the gateway core works and is tested. The model servers behind it are still simulated; real vLLM servers come next (see [Roadmap](#roadmap)).

## What it does

- **Streams tokens** to the client as they arrive.
- **Fails over** to another server on errors, hangs or crashes, but only before the client has received anything. After that, a retry would splice two different answers together, so the client gets a clear `stream_interrupted` error instead.
- **Cuts off broken servers** with health checks and a circuit breaker that sends one test request before trusting a server again.
- **Limits each API key** with a token bucket. Several gateways can share limits through Redis.
- **Refuses excess work** with a fast 503 when every server is full, rather than queueing without limit.
- **Can be operated live** over gRPC: list servers, or drain one before maintenance.
- **Exports Prometheus metrics** and finishes running requests before shutting down.

```mermaid
flowchart LR
  C[Client] -->|HTTP + API key| G[Gateway]
  G <-->|rate limits| R[(Redis)]
  G -->|least loaded| A[Model server 1]
  G --> B[Model server 2]
  G --> D[Model server 3]
  O[relayctl] -->|gRPC| G
  P[Prometheus] -->|scrapes| G
```

## Run it

You need [Go 1.26+](https://go.dev/dl/). Open three terminals in this folder.

```sh
# terminal 1: a pretend model server (start more on 8002 and 8003 if you like)
go run ./cmd/fakellm -addr 127.0.0.1:8001

# terminal 2: the gateway          (PowerShell: $env:RELAYLM_KEY="dev")
export RELAYLM_KEY=dev
go run ./cmd/gateway -debug

# terminal 3: send traffic         (PowerShell: $env:RELAYLM_KEY="dev")
export RELAYLM_KEY=dev
go run ./cmd/loadgen -rps 50 -duration 5s
go run ./cmd/relayctl list
```

With Docker, `RELAYLM_KEY=dev docker compose up --build` starts the gateway, Redis, three pretend servers and Prometheus (http://localhost:9091).

Run the tests with `go test ./...`.

## Results

Measured with `bench/run.sh` on a shared 2-core 2.1 GHz cloud VM. The load generator, gateway and simulated servers all ran on that same machine. Each simulated answer is 20 tokens over about 250 ms. **These numbers describe the gateway, not real model performance.** The kill and slow-server rows are single runs, so expect them to vary a little. Raw reports are in `bench/results/`.

| Question | Result |
|---|---|
| How much delay does the gateway add? | 0.2-0.3 ms to the first token, at both p50 and p99 (200 requests/s, 3 runs) |
| How much traffic can it carry? | 16,000 of 16,000 requests succeeded at 2,000/s. At 3,000/s it began refusing requests, because the config allows 768 at once |
| A server is killed mid-run, non-streaming | **0 of 2,400** requests failed with retries, 16 without |
| A server is killed mid-run, streaming | 13 of 2,400 broke with retries, 17 without. The 13 had already begun streaming |
| One of three servers is 10x slower | It got 5.5% of requests with least-loaded routing, 33% with round robin |

### Latency-aware routing

With one of three simulated servers 10x slower, at 200 requests/s for 20 s (one run each on a Windows PC, Ryzen 7 5800H):

| Policy | p50 | p99 | Requests sent to the slow server |
|---|---|---|---|
| `least_loaded` | 248 ms | 2,407 ms | 207 of 4,000 |
| `latency_aware` | 248 ms | 250 ms | 33 of 4,000 |

Each server is scored as recent latency x (running requests + 1), and the lowest score wins. Latency is a moving average of successful answers.

## Layout

| Path | What is there |
|---|---|
| `internal/gateway` | HTTP API, retries, streaming |
| `internal/pool` | Server choice, health, circuit breaker |
| `internal/ratelimit` | Token buckets, in memory and in Redis |
| `internal/control`, `proto` | gRPC operator API |
| `internal/fakellm` | Simulated model server that can fail on command |
| `cmd` | `gateway`, `fakellm`, `loadgen`, `relayctl` |
| `docs/GUIDE.md` | Code walkthrough and design decisions |

## Known limits

- The gRPC control API has no login. Keep its port private.
- Health and breaker state is kept per gateway, not shared.
- If Redis is down, requests are let through unlimited, by choice.
- Retries have no overall budget, so a wide outage can multiply load by up to `max_attempts`.
- With `latency_aware`, a slow server that recovers may go unnoticed in light traffic, because it gets few requests to prove it.

## Roadmap

- [x] Gateway core, failover, rate limits, load tests
- [ ] Real vLLM servers, cache-aware routing, Kubernetes, Grafana
- [ ] Quality check before routing to a cheaper model; cost tracking; dashboard
- [ ] Failure tests on a real cluster and a public benchmark write-up
