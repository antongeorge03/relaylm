#!/usr/bin/env bash
# Runs every benchmark on this machine and writes JSON reports to bench/results/.
# Takes about 3 minutes. Needs Go and curl.
set -euo pipefail
cd "$(dirname "$0")/.."
export RELAYLM_KEY=bench-key
BIN=$(mktemp -d) OUT=bench/results
mkdir -p "$OUT"
go build -o "$BIN/" ./cmd/...
declare -A PID=()
stop() { [[ -n "${PID[$1]:-}" ]] && { kill "${2:--TERM}" "${PID[$1]}" 2>/dev/null || true; wait "${PID[$1]}" 2>/dev/null || true; }; unset "PID[$1]"; }
trap 'for k in "${!PID[@]}"; do stop "$k" -9; done' EXIT

fake() { local n=$1; shift; "$BIN/fakellm" -name "r$n" -addr "127.0.0.1:800$n" "$@" 2>/dev/null & PID[r$n]=$!; }
gateway() { # policy, attempts
  sed -E "s/^policy:.*/policy: $1/; s/^max_attempts:.*/max_attempts: $2/" deploy/local.yaml > "$BIN/cfg.yaml"
  "$BIN/gateway" -config "$BIN/cfg.yaml" 2>"$BIN/gw.log" & PID[gw]=$!
  for _ in {1..50}; do curl -sf http://127.0.0.1:8088/readyz >/dev/null && return; sleep .1; done
  cat "$BIN/gw.log"; return 1
}
load() { local name=$1; shift; "$BIN/loadgen" -name "$name" "$@" > "$OUT/$name.json"
  python3 - "$OUT/$name.json" <<'P'
import json,sys
r=json.load(open(sys.argv[1]))
print(f"{r['name']:32} sent {r['sent']:6} ok {r['ok']:6} rps {r['achieved_ok_rps']:7.0f}  ttft p50/p99 {r['ttft_ms']['p50']:7.1f}/{r['ttft_ms']['p99']:7.1f}  total p50/p99 {r['total_ms']['p50']:7.1f}/{r['total_ms']['p99']:7.1f}  {r['problems'] or ''}")
P
}

echo "== 1. Added latency: straight to a model server vs through the gateway"
for n in 1 2 3; do fake $n; done
gateway least_loaded 3
for i in 1 2 3; do
  load "direct_$i"  -rps 200 -duration 10s -url http://127.0.0.1:8001
  load "gateway_$i" -rps 200 -duration 10s
done

echo "== 2. Throughput, short non-streamed answers"
for r in 1000 2000 3000 4000; do load "throughput_$r" -rps $r -duration 8s -stream=false; done
stop gw

echo "== 3. One of three servers is killed (kill -9) at 4s and comes back at 8s"
for stream in false true; do for tries in 1 3; do
  gateway least_loaded $tries
  ( sleep 0.1 ) ; load "kill_stream-${stream}_attempts-${tries}" -rps 200 -duration 12s -stream=$stream & L=$!
  sleep 4; stop r1 -9; sleep 4; fake 1; wait $L; stop gw
done; done

echo "== 4. One of three servers is 10x slower"
stop r3; fake 3 -ttft 500ms -gap 100ms
for p in round_robin least_loaded; do
  gateway $p 3; load "slow_$p" -rps 200 -duration 12s
  curl -s http://127.0.0.1:8088/metrics | grep '^relaylm_upstream_attempts_total' | tee "$OUT/slow_$p.share.txt"
  stop gw
done
