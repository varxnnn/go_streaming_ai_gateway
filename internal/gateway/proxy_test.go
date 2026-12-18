package gateway

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varxnnn/go_streaming_ai_gateway/internal/config"
)

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url %q: %v", raw, err)
	}
	return u
}

func newTestGateway(routes []config.Route, threshold int, reset time.Duration) (*Gateway, *Metrics, *Router) {
	return newTestGatewayWithLogger(routes, threshold, reset, slog.New(slog.NewJSONHandler(io.Discard, nil)))
}

func newTestGatewayWithLogger(routes []config.Route, threshold int, reset time.Duration, logger *slog.Logger) (*Gateway, *Metrics, *Router) {
	cfg := &config.Config{
		MaxBodyBytes:            1 << 20,
		ResponseHeaderTimeoutMs: 2000,
		BreakerFailureThreshold: threshold,
		BreakerResetTimeoutMs:   int(reset.Milliseconds()),
		Routes:                  routes,
	}
	metrics := NewMetrics()
	router := NewRouter(routes, threshold, reset)
	return NewGateway(cfg, router, metrics, logger), metrics, router
}

func TestSSEImmediateStreaming(t *testing.T) {
	releaseSecondChunk := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("expected flusher")
			return
		}
		_, _ = io.WriteString(w, "data: chunk1\n\n")
		flusher.Flush()
		<-releaseSecondChunk
		_, _ = io.WriteString(w, "data: chunk2\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	gw, _, _ := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams:  []config.Upstream{{Name: "vertex_primary", URL: upstream.URL, ParsedURL: mustParseURL(t, upstream.URL), CostRank: 1}},
	}}, 3, 5*time.Second)

	srv := httptest.NewServer(gw)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/ai/stream")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	line1, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line1, "chunk1") {
		close(releaseSecondChunk)
		t.Fatalf("expected immediate chunk1 before release, got %q err=%v", line1, err)
	}
	close(releaseSecondChunk)
	rest, _ := io.ReadAll(reader)
	if !strings.Contains(string(rest), "chunk2") {
		t.Fatalf("expected chunk2 in remainder, got %q", string(rest))
	}
}

func TestFailoverOn429VertexToHosted(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	defer primary.Close()

	hosted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
	defer hosted.Close()

	gw, metrics, _ := newTestGateway([]config.Route{{
		Name:        "ai",
		PathPrefix:  "/v1/ai",
		StripPrefix: true,
		Upstreams: []config.Upstream{
			{Name: "vertex_gemini_primary", URL: primary.URL, ParsedURL: mustParseURL(t, primary.URL), CostRank: 1, Priority: 1},
			{Name: "hosted_vertex_engine", URL: hosted.URL, ParsedURL: mustParseURL(t, hosted.URL), CostRank: 2, Priority: 1},
		},
	}}, 3, 5*time.Second)

	req := httptest.NewRequest(http.MethodPost, "/v1/ai/models/gemini:streamGenerateContent", bytes.NewBufferString(`{"prompt":"hi"}`))
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after failover, got %d", rec.Code)
	}
	if rec.Header().Get("X-Gateway-Upstream") != "hosted_vertex_engine" {
		t.Fatalf("unexpected X-Gateway-Upstream header: %q", rec.Header().Get("X-Gateway-Upstream"))
	}
	if rec.Header().Get("X-Upstream-Provider") != "hosted_vertex_engine" {
		t.Fatalf("unexpected X-Upstream-Provider header: %q", rec.Header().Get("X-Upstream-Provider"))
	}
	if rec.Header().Get("X-Failover-Attempt") != "2" {
		t.Fatalf("expected attempt 2, got %q", rec.Header().Get("X-Failover-Attempt"))
	}
	if rec.Body.String() != `{"prompt":"hi"}` {
		t.Fatalf("request body not preserved across failover: %q", rec.Body.String())
	}
	if metrics.FailoversTotal.Load() != 1 {
		t.Fatalf("expected 1 failover metric, got %d", metrics.FailoversTotal.Load())
	}
}

func TestOversizedBodyReturns413(t *testing.T) {
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	gw, _, _ := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams:  []config.Upstream{{Name: "p1", URL: upstream.URL, ParsedURL: mustParseURL(t, upstream.URL), CostRank: 1}},
	}}, 3, 5*time.Second)
	gw.cfg.MaxBodyBytes = 16

	req := httptest.NewRequest(http.MethodPost, "/v1/ai/chat", bytes.NewBufferString(strings.Repeat("a", 32)))
	req.Header.Set("X-Request-ID", "req-413-test")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") != "req-413-test" {
		t.Fatalf("expected X-Request-ID preserved on 413")
	}
	if upstreamCalls.Load() != 0 {
		t.Fatalf("expected upstream not to be called for oversized body, got %d", upstreamCalls.Load())
	}
}

func TestMidStreamAbortDoesNotRetry(t *testing.T) {
	var backupCalls atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: partial\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}
	}))
	defer primary.Close()

	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		backupCalls.Add(1)
		_, _ = io.WriteString(w, "data: fallback\n\n")
	}))
	defer backup.Close()

	gw, metrics, _ := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams: []config.Upstream{
			{Name: "p1", URL: primary.URL, ParsedURL: mustParseURL(t, primary.URL), CostRank: 1},
			{Name: "p2", URL: backup.URL, ParsedURL: mustParseURL(t, backup.URL), CostRank: 2},
		},
	}}, 3, 5*time.Second)

	srv := httptest.NewServer(gw)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/ai/stream")
	if err != nil {
		t.Fatalf("expected initial 200 headers before stream abort, got err=%v", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "data: partial") {
		t.Fatalf("expected first SSE chunk before abort, got %q", string(body))
	}
	if strings.Contains(string(body), "fallback") || backupCalls.Load() != 0 {
		t.Fatalf("expected no retry/failover after headers sent, backupCalls=%d body=%q", backupCalls.Load(), string(body))
	}
	if metrics.FailoversTotal.Load() != 0 {
		t.Fatalf("expected 0 failovers after headers sent, got %d", metrics.FailoversTotal.Load())
	}
}

func TestCircuitBreakerTripsAndRecovers(t *testing.T) {
	var primaryCalls atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCalls.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer primary.Close()

	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "fallback-ok")
	}))
	defer fallback.Close()

	gw, metrics, router := newTestGateway([]config.Route{{
		Name:       "data",
		PathPrefix: "/v1/data",
		Upstreams: []config.Upstream{
			{Name: "data_primary", URL: primary.URL, ParsedURL: mustParseURL(t, primary.URL), CostRank: 1},
			{Name: "data_fallback", URL: fallback.URL, ParsedURL: mustParseURL(t, fallback.URL), CostRank: 2},
		},
	}}, 2, 40*time.Millisecond)

	for range 3 {
		req := httptest.NewRequest(http.MethodGet, "/v1/data/items", nil)
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}

	if primaryCalls.Load() != 2 {
		t.Fatalf("expected breaker to open after 2 failures, got %d calls", primaryCalls.Load())
	}
	if metrics.BreakerTripsTotal.Load() != 1 {
		t.Fatalf("expected 1 breaker trip, got %d", metrics.BreakerTripsTotal.Load())
	}

	time.Sleep(60 * time.Millisecond)
	if !router.Breaker("data_primary").Allow() {
		t.Fatalf("expected breaker to allow half open probe after reset timeout")
	}
}

func TestAllCircuitsOpenReturns503(t *testing.T) {
	gw, _, router := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams: []config.Upstream{
			{Name: "p1", URL: "https://p1.example.com", ParsedURL: mustParseURL(t, "https://p1.example.com"), CostRank: 1},
		},
	}}, 1, 10*time.Second)
	router.Breaker("p1").RecordFailure()

	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/ai/models", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when all circuits open, got %d", rec.Code)
	}
}

func TestAllUpstreamsFailReturns502(t *testing.T) {
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer down.Close()

	gw, _, _ := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams: []config.Upstream{
			{Name: "p1", URL: down.URL, ParsedURL: mustParseURL(t, down.URL), CostRank: 1},
			{Name: "p2", URL: down.URL, ParsedURL: mustParseURL(t, down.URL), CostRank: 2},
		},
	}}, 5, 5*time.Second)

	req := httptest.NewRequest(http.MethodPost, "/v1/ai/chat", bytes.NewBufferString("{}"))
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d", rec.Code)
	}
}

func TestUnmatchedRouteReturns404(t *testing.T) {
	gw, _, _ := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams:  []config.Upstream{{Name: "p1", URL: "https://p1.example.com", ParsedURL: mustParseURL(t, "https://p1.example.com"), CostRank: 1}},
	}}, 3, 5*time.Second)

	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/unknown", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatalf("expected generated X-Request-ID on 404")
	}
}

func TestClientCancelDoesNotTripBreaker(t *testing.T) {
	var backupCalls atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer primary.Close()

	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		backupCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer backup.Close()

	gw, metrics, router := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams: []config.Upstream{
			{Name: "p1", URL: primary.URL, ParsedURL: mustParseURL(t, primary.URL), CostRank: 1},
			{Name: "p2", URL: backup.URL, ParsedURL: mustParseURL(t, backup.URL), CostRank: 2},
		},
	}}, 1, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/v1/ai/stream", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if backupCalls.Load() != 0 {
		t.Fatalf("expected backup not to be called after client cancel, got %d", backupCalls.Load())
	}
	if router.Breaker("p1").IsOpen() || metrics.BreakerTripsTotal.Load() != 0 {
		t.Fatalf("client cancel must not trip circuit breaker")
	}
}

func TestHeaderAndSecretHygiene(t *testing.T) {
	t.Setenv("UPSTREAM_SECRET_ENV", "super-secret-value")

	var gotAuth, gotAPIKey, gotProxyAuth, gotReqID string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAPIKey = r.Header.Get("X-API-Key")
		gotProxyAuth = r.Header.Get("Proxy-Authorization")
		gotReqID = r.Header.Get("X-Request-ID")
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	gw, _, _ := newTestGatewayWithLogger([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams: []config.Upstream{
			{
				Name:       "custom_upstream",
				URL:        upstream.URL,
				ParsedURL:  mustParseURL(t, upstream.URL),
				AuthEnv:    "UPSTREAM_SECRET_ENV",
				AuthHeader: "X-Custom-Auth",
				CostRank:   1,
			},
			{
				Name:      "unreachable_upstream",
				URL:       "http://127.0.0.1:1",
				ParsedURL: mustParseURL(t, "http://127.0.0.1:1"),
				AuthEnv:   "UPSTREAM_SECRET_ENV",
				CostRank:  2,
			},
		},
	}}, 3, 5*time.Second, logger)

	req := httptest.NewRequest(http.MethodGet, "/v1/ai/test", nil)
	req.Header.Set("Authorization", "Bearer client-token-must-strip")
	req.Header.Set("Proxy-Authorization", "Basic leak")
	req.Header.Set("X-API-Key", "client-key-must-strip")
	req.Header.Set("X-Request-ID", "trace-xyz")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if gotAuth != "" || gotAPIKey != "" || gotProxyAuth != "" {
		t.Fatalf("sensitive client headers leaked: auth=%q apiKey=%q proxy=%q", gotAuth, gotAPIKey, gotProxyAuth)
	}
	if gotReqID != "trace-xyz" || rec.Header().Get("X-Request-ID") != "trace-xyz" {
		t.Fatalf("expected X-Request-ID trace-xyz propagated, got req=%q resp=%q", gotReqID, rec.Header().Get("X-Request-ID"))
	}
	if rec.Header().Get("X-Gateway-Upstream") != "custom_upstream" {
		t.Fatalf("expected X-Gateway-Upstream header")
	}

	if red := gw.redactSecrets("failed calling with super-secret-value"); strings.Contains(red, "super-secret-value") || !strings.Contains(red, "[REDACTED]") {
		t.Fatalf("secret redaction failed: %q", red)
	}
}

func TestMetricsPrometheusExposition(t *testing.T) {
	gw, metrics, _ := newTestGateway([]config.Route{{
		Name:       "ai",
		PathPrefix: "/v1/ai",
		Upstreams: []config.Upstream{
			{Name: `provider-"a"\test`, URL: "https://example.com", ParsedURL: mustParseURL(t, "https://example.com"), CostRank: 1},
		},
	}}, 3, 5*time.Second)

	_ = gw
	metrics.RequestsTotal.Add(2)
	metrics.RecordUpstreamStatus(`provider-"a"\test`, 200)
	metrics.RecordUpstreamDuration(`provider-"a"\test`, 25*time.Millisecond)

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("unexpected metrics Content-Type: %q", ct)
	}
	for _, want := range []string{
		"# HELP gateway_requests_total ",
		"# TYPE gateway_requests_total counter",
		"gateway_requests_total 2",
		"# HELP gateway_upstream_responses_total ",
		`gateway_upstream_responses_total{provider="provider-\"a\"\\test",class="2xx"} 1`,
		"# HELP gateway_upstream_request_duration_seconds ",
		"# TYPE gateway_upstream_request_duration_seconds summary",
		"gateway_upstream_request_duration_seconds_count{provider=",
		"# HELP gateway_circuit_breaker_state ",
		"# TYPE gateway_circuit_breaker_state gauge",
		`gateway_circuit_breaker_state{provider="provider-\"a\"\\test"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, body)
		}
	}
}

func TestLongestPrefixRoutingAndCostSort(t *testing.T) {
	routes := []config.Route{
		{
			Name:       "catchall",
			PathPrefix: "/v1",
			Upstreams:  []config.Upstream{{Name: "generic", URL: "https://generic.example.com", ParsedURL: mustParseURL(t, "https://generic.example.com"), CostRank: 1}},
		},
		{
			Name:       "ai_route",
			PathPrefix: "/v1/ai",
			Upstreams: []config.Upstream{
				{Name: "expensive_backup", URL: "https://backup.example.com", ParsedURL: mustParseURL(t, "https://backup.example.com"), CostRank: 3, Priority: 1},
				{Name: "cheap_secondary", URL: "https://mid.example.com", ParsedURL: mustParseURL(t, "https://mid.example.com"), CostRank: 1, Priority: 2},
				{Name: "cheap_primary", URL: "https://primary.example.com", ParsedURL: mustParseURL(t, "https://primary.example.com"), CostRank: 1, Priority: 1},
			},
		},
	}

	router := NewRouter(routes, 3, 5*time.Second)
	matched, ok := router.Match("/v1/ai/stream")
	if !ok || matched.Name != "ai_route" {
		t.Fatalf("expected ai_route match, got %+v", matched)
	}
	cands := router.SelectCandidates(matched)
	if cands[0].Name != "cheap_primary" || cands[1].Name != "cheap_secondary" || cands[2].Name != "expensive_backup" {
		t.Fatalf("unexpected candidate order: %+v", cands)
	}
}

func BenchmarkProxyPassThrough(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	defer upstream.Close()

	u, _ := url.Parse(upstream.URL)
	routes := []config.Route{{
		Name:       "bench",
		PathPrefix: "/v1/ai",
		Upstreams:  []config.Upstream{{Name: "p1", URL: upstream.URL, ParsedURL: u, CostRank: 1}},
	}}
	gw, _, _ := newTestGateway(routes, 5, 30*time.Second)
	srv := httptest.NewServer(gw)
	defer srv.Close()

	client := srv.Client()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Get(srv.URL + "/v1/ai/ping")
		if err != nil {
			b.Fatalf("bench request failed: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}
