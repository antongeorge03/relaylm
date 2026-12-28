# Understanding RelayLM

Read this with the code open. The aim is that you can explain and change every part yourself.

## Follow one request

1. `cmd/gateway/main.go` reads the config, builds the parts and starts two servers: HTTP for clients, gRPC for operators.
2. `gateway.go`, `serve`: check the API key, spend a rate-limit token, read the body.
3. `gateway.go`, `relay`: the retry loop. It asks the pool for a server, tries it, and moves on if that was safe.
4. `pool.go`, `Acquire`: skip servers that are unhealthy, draining, cut off or full, then let the policy pick one.
5. `gateway.go`, `attempt`: send the request and copy tokens back as they arrive.
6. `pool.go`, `Done`: free the slot and tell the circuit breaker how it went.

## Go you will meet

| Go | What it means | Closest thing you know |
|---|---|---|
| `x, err := f()` | Errors are returned values that you check | Python exceptions, but explicit |
| `defer f()` | Run `f` when this function returns | Java `finally` |
| `go f()` / `wg.Go(f)` | Run `f` at the same time, in a cheap thread | Java virtual threads |
| `chan` + `select` | Wait for whichever message arrives first | `BlockingQueue`, `asyncio.wait` |
| `context.Context` | Carries "stop now" down through every call | `CancellationToken` |
| `sync.Mutex` | One goroutine at a time | Java `synchronized` |
| `type Policy interface` | Any type with the right methods fits; no `implements` | Python duck typing, but checked |
| `func (p *Pool) Add()` | A method on `Pool` | Class method |

The official [Tour of Go](https://go.dev/tour/) covers all of this.

## Questions an interviewer may ask

**Why not retry a stream that broke halfway?** The second server would write a different answer. Joining two halves gives text no model produced. So the gateway retries only while `c.code == 0`, meaning nothing has been sent.

**Why is choosing a server under one lock?** If checking for a free slot and taking it were separate steps, two requests could both see the last slot and both take it. The work under the lock is a scan of a few servers.

**Health checks and a circuit breaker: why both?** A server can answer `/health` while failing real requests. Health checks notice a dead process; the breaker notices failing work.

**Why does the breaker ignore some results?** A request sent before the breaker opened may finish later. Its result is old news, so only the test request may close the breaker.

**Why does a client hanging up not count as a failure?** It says nothing about the server. Counting it would let impatient clients knock out healthy servers.

**Why a Lua script in Redis?** Read, refill and spend must happen as one step, or two gateways could spend the same token.

**Why let requests through when Redis is down?** Here, brief over-use is better than a full outage. For a paid API with hard limits you might choose the opposite.

**What is coordinated omission?** A load tester that waits for each answer slows down when the server does, so it hides the delays. `loadgen` starts requests on schedule and measures from the scheduled time.

**Why did p99 stay high with a slow server, even with least-loaded routing?** The slow server still gets some requests, and p99 only needs 1% of them to be slow. A latency-aware policy would be the next step.

## Exercises, easiest first

Do these before putting the project on your resume.

1. Start three fake servers and `loadgen`, then stop one. Watch `relayctl list` and the logs.
2. Break one with `curl -X POST localhost:8001/admin/mode/hang` and explain every log line that follows.
3. In `pool.go`, delete the `if r.breaker != closed` check in `Done`. Which test fails, and why?
4. Add a `random` policy in `policy.go`, with a test.
5. Add a `latency_aware` policy that prefers servers with a low recent response time. Compare it with `bench/run.sh`.
6. Add a retry budget: at most 10% of requests may be retries.
7. Begin weeks 3-4: a `cache_aware` policy that sends prompts with the same opening text to the same server. `Acquire` will need to pass the prompt to the policy.
