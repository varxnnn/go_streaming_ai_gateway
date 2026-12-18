package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/varxnnn/go_streaming_ai_gateway/internal/gateway"
)

func TestHealthzReadyzAndMetricsHandlers(t *testing.T) {
	metrics := gateway.NewMetrics()
	metrics.RequestsTotal.Add(4)

	var ready atomic.Bool
	ready.Store(true)

	fallback := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	mux := newMux(fallback, metrics, &ready)

	// /healthz returns 200 and echoes X-Request-ID.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Request-ID", "req-health-1")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("unexpected /healthz response: code=%d body=%q", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Request-ID") != "req-health-1" {
		t.Fatalf("expected X-Request-ID echoed on /healthz")
	}

	// /readyz returns 200 when ready, and flips immediately to 503 when ready=false.
	reqReady := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recReady := httptest.NewRecorder()
	mux.ServeHTTP(recReady, reqReady)
	if recReady.Code != http.StatusOK || recReady.Body.String() != "ready" {
		t.Fatalf("unexpected /readyz when ready: code=%d body=%q", recReady.Code, recReady.Body.String())
	}

	ready.Store(false)
	recShuttingDown := httptest.NewRecorder()
	mux.ServeHTTP(recShuttingDown, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recShuttingDown.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz during shutdown, got %d", recShuttingDown.Code)
	}

	// /metrics returns Prometheus text exposition.
	recMetrics := httptest.NewRecorder()
	mux.ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(recMetrics.Result().Body)
	if recMetrics.Code != http.StatusOK || len(body) == 0 {
		t.Fatalf("expected 200 and non-empty /metrics output, got %d", recMetrics.Code)
	}
}
