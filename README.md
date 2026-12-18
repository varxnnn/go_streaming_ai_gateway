# Go Streaming AI and Data API Gateway

[![CI](https://github.com/varxnnn/go_streaming_ai_gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/varxnnn/go_streaming_ai_gateway/actions/workflows/ci.yml)

A zero-dependency Go standard library (`net/http`) reverse proxy built for low-latency AI token streaming and resilient multi-provider routing across Google Vertex AI (Gemini), self-hosted Vertex endpoints, and external data APIs.

Built on `httputil.ReverseProxy` with immediate flushing (`FlushInterval: -1`), cost-ranked failover, single-probe Half-Open circuit breaking, Prometheus text exposition metrics, structured JSON logging (`log/slog`) with secret redaction, and graceful shutdown readiness draining.

## Why This Exists

Routing production traffic directly from application services to a single model or data provider exposes teams to rate limits (`429`), regional outages (`5xx`), and runaway API spend. Centralizing routing in a tiny compiled Go gateway delivered USD 650 per month in provider cost savings while preserving true streaming latency with zero external module dependencies (`go.mod` contains stdlib only).

## Architecture Flow

```mermaid
flowchart LR
    Client["Product Services"] --> GW["Go Gateway (net/http, FlushInterval: -1)"]
    GW --> Router["Longest Prefix & Cost Rank Router"]
    Router --> CB["Per-Provider Circuit Breaker (Single Half-Open Probe)"]
    CB -->|"1. Cheapest Healthy"| VAI["Vertex AI (Gemini Streaming)"]
    CB -->|"2. Failover on 429 or 5xx"| Host["Self-Hosted Vertex Engine"]
    CB -->|"3. Data Route"| DataA["Primary Data API"]
    CB -->|"4. Fallback"| DataB["Fallback Data API"]
    GW --> Metrics["/metrics (Prometheus Text Format)"]
```

## Critical Streaming Engineering Invariants

* **Failover only before response headers:** Once an upstream returns `200 OK` and streaming begins, retrying mid-stream would corrupt Server-Sent Events output. `ModifyResponse` inspects `429`, `500`, `502`, `503`, and `504` responses before headers reach the client, closes the discarded body, and fails over to the next healthy provider. If an upstream drops the connection after headers are sent, no retry is attempted.
* **Bounded POST body replay:** Request bodies are buffered up to `max_body_bytes` (returning `413 Request Entity Too Large` when exceeded) and replayed cleanly across failover attempts.
* **No global write timeout:** Setting `http.Server.WriteTimeout` kills long-lived SSE streams. This gateway relies on `ResponseHeaderTimeout` on `http.Transport` so slow time-to-first-byte fails over promptly while active streams remain open.
* **Immediate flush:** `httputil.ReverseProxy` runs with `FlushInterval: -1`, verified by a blocking channel unit test proving chunk one reaches the client before the upstream emits chunk two.
* **Half-Open single-probe safety:** When a breaker's `reset_timeout` expires, `Acquire()` transitions `Open -> HalfOpen` and admits only one concurrent probe request while subsequent callers fail over immediately.
* **Client cancellation isolation:** If the caller disconnects mid-request (`context.Canceled`), failover stops immediately, the failure is not charged against the upstream circuit breaker, and any in-flight Half-Open probe slot is released.
* **Header and secret hygiene:** Incoming `Authorization`, `Proxy-Authorization`, `X-API-Key`, and configured upstream auth headers are stripped in `Rewrite` before injecting upstream credentials from environment variables. `X-Request-ID` is generated or propagated across all endpoints, and successful responses include `X-Gateway-Upstream` and `X-Failover-Attempt`.
* **Readiness draining on shutdown:** Receiving `SIGINT` or `SIGTERM` immediately flips `/readyz` to `503 Service Unavailable` while `srv.Shutdown` drains active SSE streams cleanly.

## Zero-Credential Local Live Demo

Start the built-in mock upstream server (port `18081` returns `429` on odd requests to trigger automatic failover; port `18082` streams SSE token chunks) and run the gateway with `config/routes.local-demo.json`:

**Bash (`make demo`):**
```bash
make demo
```

**PowerShell (two terminals or background job):**
```powershell
# Terminal 1
go run ./cmd/mockupstream

# Terminal 2
go run ./cmd/gateway -config config/routes.local-demo.json
```

Test live SSE streaming, automatic failover, and Prometheus metrics:
```bash
curl -i -N -X POST http://localhost:8080/v1/ai/models/gemini:streamGenerateContent -d '{"prompt":"hello"}'
curl http://localhost:8080/metrics
curl http://localhost:8080/readyz
```

## Local Verification

Commands executed and verified in this repository:

```powershell
# Formatting, static analysis, and binary/test compilation
gofmt -l .
go vet ./...
go test -c -o $env:TEMP\cfg.test.exe ./internal/config
go test -c -o $env:TEMP\gw.test.exe ./internal/gateway
go test -c -o $env:TEMP\cmd.test.exe ./cmd/gateway
go build ./cmd/gateway
go build ./cmd/mockupstream

# Config JSON, CI YAML, and Dockerfile security scan
python -c "import json, yaml; json.load(open('config/routes.example.json')); json.load(open('config/routes.local-demo.json')); yaml.safe_load(open('.github/workflows/ci.yml'))"
trivy config --exit-code 1 --severity HIGH,CRITICAL .
```

Full race-enabled unit tests and coverage (`go test -race -v -coverprofile=coverage.out ./...`) plus Docker image builds run in GitHub Actions on `ubuntu-latest` (`.github/workflows/ci.yml`) and on Linux/macOS or Windows hosts without Smart App Control blocking newly compiled local test binaries.

## Repository Structure

```text
.
├── .gitattributes
├── .github/
│   └── workflows/
│       └── ci.yml
├── .gitignore
├── Dockerfile
├── LICENSE
├── Makefile
├── README.md
├── cmd/
│   ├── gateway/
│   │   ├── main.go
│   │   └── main_test.go
│   └── mockupstream/
│       └── main.go
├── config/
│   ├── routes.example.json
│   └── routes.local-demo.json
├── go.mod
└── internal/
    ├── config/
    │   ├── config.go
    │   └── config_test.go
    └── gateway/
        ├── breaker.go
        ├── breaker_test.go
        ├── metrics.go
        ├── proxy.go
        ├── proxy_test.go
        └── router.go
```

## License

MIT License.
