package gateway

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type latencyAggregate struct {
	sumSeconds float64
	count      uint64
}

// Metrics tracks gateway requests, failovers, breaker state, and upstream latency.
type Metrics struct {
	RequestsTotal     atomic.Uint64
	FailoversTotal    atomic.Uint64
	BreakerTripsTotal atomic.Uint64

	mu            sync.Mutex
	upstreamHits  map[string]uint64
	upstreamDur   map[string]latencyAggregate
	breakerReader func() map[string]BreakerState
}

// NewMetrics allocates an empty Metrics registry.
func NewMetrics() *Metrics {
	return &Metrics{
		upstreamHits: make(map[string]uint64),
		upstreamDur:  make(map[string]latencyAggregate),
	}
}

// SetBreakerReader registers a callback used to expose current circuit breaker states on /metrics.
func (m *Metrics) SetBreakerReader(fn func() map[string]BreakerState) {
	m.mu.Lock()
	m.breakerReader = fn
	m.mu.Unlock()
}

// RecordUpstreamStatus increments the response counter for a provider and HTTP status class.
func (m *Metrics) RecordUpstreamStatus(provider string, status int) {
	class := "err"
	switch {
	case status == 429:
		class = "429"
	case status >= 500:
		class = "5xx"
	case status >= 400:
		class = "4xx"
	case status >= 200:
		class = "2xx"
	}
	key := provider + "\x00" + class
	m.mu.Lock()
	m.upstreamHits[key]++
	m.mu.Unlock()
}

// RecordUpstreamDuration records the observed duration of an upstream attempt.
func (m *Metrics) RecordUpstreamDuration(provider string, d time.Duration) {
	m.mu.Lock()
	agg := m.upstreamDur[provider]
	agg.sumSeconds += d.Seconds()
	agg.count++
	m.upstreamDur[provider] = agg
	m.mu.Unlock()
}

// Handler returns an http.HandlerFunc rendering Prometheus text exposition format.
func (m *Metrics) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Request-ID")
		if reqID != "" {
			w.Header().Set("X-Request-ID", reqID)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

		var b strings.Builder
		fmt.Fprintf(&b, "# HELP gateway_requests_total Total HTTP requests handled by the gateway proxy.\n")
		fmt.Fprintf(&b, "# TYPE gateway_requests_total counter\n")
		fmt.Fprintf(&b, "gateway_requests_total %d\n", m.RequestsTotal.Load())

		fmt.Fprintf(&b, "# HELP gateway_failovers_total Total upstream failovers triggered before response headers.\n")
		fmt.Fprintf(&b, "# TYPE gateway_failovers_total counter\n")
		fmt.Fprintf(&b, "gateway_failovers_total %d\n", m.FailoversTotal.Load())

		fmt.Fprintf(&b, "# HELP gateway_circuit_breaker_trips_total Total circuit breaker transitions to open state.\n")
		fmt.Fprintf(&b, "# TYPE gateway_circuit_breaker_trips_total counter\n")
		fmt.Fprintf(&b, "gateway_circuit_breaker_trips_total %d\n", m.BreakerTripsTotal.Load())

		m.mu.Lock()
		hitKeys := make([]string, 0, len(m.upstreamHits))
		for k := range m.upstreamHits {
			hitKeys = append(hitKeys, k)
		}
		sort.Strings(hitKeys)

		durKeys := make([]string, 0, len(m.upstreamDur))
		for k := range m.upstreamDur {
			durKeys = append(durKeys, k)
		}
		sort.Strings(durKeys)

		reader := m.breakerReader

		fmt.Fprintf(&b, "# HELP gateway_upstream_responses_total Upstream attempt outcomes by provider and status class.\n")
		fmt.Fprintf(&b, "# TYPE gateway_upstream_responses_total counter\n")
		for _, k := range hitKeys {
			parts := strings.SplitN(k, "\x00", 2)
			fmt.Fprintf(&b, "gateway_upstream_responses_total{provider=\"%s\",class=\"%s\"} %d\n",
				escapePromLabel(parts[0]), escapePromLabel(parts[1]), m.upstreamHits[k])
		}

		fmt.Fprintf(&b, "# HELP gateway_upstream_request_duration_seconds Upstream attempt latency summary in seconds.\n")
		fmt.Fprintf(&b, "# TYPE gateway_upstream_request_duration_seconds summary\n")
		for _, p := range durKeys {
			agg := m.upstreamDur[p]
			escaped := escapePromLabel(p)
			fmt.Fprintf(&b, "gateway_upstream_request_duration_seconds_sum{provider=\"%s\"} %.6f\n", escaped, agg.sumSeconds)
			fmt.Fprintf(&b, "gateway_upstream_request_duration_seconds_count{provider=\"%s\"} %d\n", escaped, agg.count)
		}
		m.mu.Unlock()

		if reader != nil {
			states := reader()
			stateKeys := make([]string, 0, len(states))
			for k := range states {
				stateKeys = append(stateKeys, k)
			}
			sort.Strings(stateKeys)

			fmt.Fprintf(&b, "# HELP gateway_circuit_breaker_state Current circuit breaker state per provider (0=closed, 1=open, 2=half_open).\n")
			fmt.Fprintf(&b, "# TYPE gateway_circuit_breaker_state gauge\n")
			for _, p := range stateKeys {
				fmt.Fprintf(&b, "gateway_circuit_breaker_state{provider=\"%s\"} %d\n", escapePromLabel(p), int(states[p]))
			}
		}

		_, _ = w.Write([]byte(b.String()))
	}
}

func escapePromLabel(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return r.Replace(v)
}
