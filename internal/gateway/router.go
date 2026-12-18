package gateway

import (
	"sort"
	"strings"
	"time"

	"github.com/varxnnn/go_streaming_ai_gateway/internal/config"
)

// Router performs longest-prefix route matching and cost/priority upstream ordering.
type Router struct {
	routes   []config.Route
	breakers map[string]*CircuitBreaker
}

// NewRouter initializes sorted routes and per-upstream circuit breakers.
func NewRouter(routes []config.Route, failureThreshold int, resetTimeout time.Duration) *Router {
	ordered := make([]config.Route, len(routes))
	copy(ordered, routes)
	sort.SliceStable(ordered, func(i, j int) bool {
		return len(ordered[i].PathPrefix) > len(ordered[j].PathPrefix)
	})

	breakers := make(map[string]*CircuitBreaker)
	for _, rt := range ordered {
		for _, u := range rt.Upstreams {
			if _, exists := breakers[u.Name]; !exists {
				breakers[u.Name] = NewCircuitBreaker(failureThreshold, resetTimeout)
			}
		}
	}

	return &Router{
		routes:   ordered,
		breakers: breakers,
	}
}

// Match returns the route with the longest matching path prefix.
func (r *Router) Match(path string) (config.Route, bool) {
	for _, rt := range r.routes {
		if strings.HasPrefix(path, rt.PathPrefix) {
			return rt, true
		}
	}
	return config.Route{}, false
}

// SelectCandidates returns currently attemptable upstreams ordered by CostRank, Priority, and Name.
// It inspects breaker state without consuming a Half-Open probe slot.
func (r *Router) SelectCandidates(route config.Route) []config.Upstream {
	healthy := make([]config.Upstream, 0, len(route.Upstreams))
	for _, u := range route.Upstreams {
		if r.breakers[u.Name].CanAttempt() {
			healthy = append(healthy, u)
		}
	}
	sort.Slice(healthy, func(i, j int) bool {
		if healthy[i].CostRank != healthy[j].CostRank {
			return healthy[i].CostRank < healthy[j].CostRank
		}
		if healthy[i].Priority != healthy[j].Priority {
			return healthy[i].Priority < healthy[j].Priority
		}
		return healthy[i].Name < healthy[j].Name
	})
	return healthy
}

// Breaker returns the circuit breaker associated with an upstream name.
func (r *Router) Breaker(name string) *CircuitBreaker {
	return r.breakers[name]
}

// BreakerStates returns a snapshot of all circuit breaker states keyed by upstream name.
func (r *Router) BreakerStates() map[string]BreakerState {
	snapshot := make(map[string]BreakerState, len(r.breakers))
	for name, cb := range r.breakers {
		snapshot[name] = cb.State()
	}
	return snapshot
}
