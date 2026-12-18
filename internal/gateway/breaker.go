package gateway

import (
	"sync"
	"time"
)

// BreakerState represents the current circuit breaker state.
type BreakerState int

const (
	StateClosed BreakerState = iota
	StateOpen
	StateHalfOpen
)

// CircuitBreaker guards an upstream provider against cascading failures.
// When openUntil elapses, only a single concurrent probe is permitted in Half-Open state.
type CircuitBreaker struct {
	mu                  sync.Mutex
	failureThreshold    int
	resetTimeout        time.Duration
	state               BreakerState
	consecutiveFailures int
	openUntil           time.Time
	probeInFlight       bool
	now                 func() time.Time
}

// NewCircuitBreaker constructs a circuit breaker with the given failure threshold and cooldown.
func NewCircuitBreaker(failureThreshold int, resetTimeout time.Duration) *CircuitBreaker {
	if failureThreshold < 1 {
		failureThreshold = 1
	}
	return &CircuitBreaker{
		failureThreshold: failureThreshold,
		resetTimeout:     resetTimeout,
		state:            StateClosed,
		now:              time.Now,
	}
}

// CanAttempt reports whether an upstream can currently be attempted without claiming a probe slot.
func (cb *CircuitBreaker) CanAttempt() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	switch cb.state {
	case StateClosed:
		return true
	case StateOpen:
		return !cb.now().Before(cb.openUntil)
	case StateHalfOpen:
		return !cb.probeInFlight
	default:
		return false
	}
}

// Acquire checks whether a request may proceed and claims the single Half-Open probe slot if transitioning.
func (cb *CircuitBreaker) Acquire() (allowed bool, isProbe bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		return true, false
	case StateOpen:
		if cb.now().Before(cb.openUntil) {
			return false, false
		}
		cb.state = StateHalfOpen
		cb.probeInFlight = true
		return true, true
	case StateHalfOpen:
		if cb.probeInFlight {
			return false, false
		}
		cb.probeInFlight = true
		return true, true
	default:
		return false, false
	}
}

// Allow reports whether a request is currently allowed through the breaker.
func (cb *CircuitBreaker) Allow() bool {
	allowed, _ := cb.Acquire()
	return allowed
}

// CancelProbe releases an in-flight Half-Open probe slot when a client disconnects before completion.
func (cb *CircuitBreaker) CancelProbe() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateHalfOpen {
		cb.probeInFlight = false
	}
}

// RecordSuccess resets the breaker back to Closed state.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateClosed
	cb.consecutiveFailures = 0
	cb.openUntil = time.Time{}
	cb.probeInFlight = false
}

// RecordFailure records an upstream failure and returns true if this call opened or re-opened the circuit.
func (cb *CircuitBreaker) RecordFailure() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.now()
	cb.consecutiveFailures++

	if cb.state == StateHalfOpen {
		cb.state = StateOpen
		cb.openUntil = now.Add(cb.resetTimeout)
		cb.probeInFlight = false
		return true
	}

	if cb.state == StateClosed && cb.consecutiveFailures >= cb.failureThreshold {
		cb.state = StateOpen
		cb.openUntil = now.Add(cb.resetTimeout)
		return true
	}

	if cb.state == StateOpen && !now.Before(cb.openUntil) {
		cb.openUntil = now.Add(cb.resetTimeout)
		return true
	}

	return false
}

// IsOpen reports whether the circuit is currently open and cooling down.
func (cb *CircuitBreaker) IsOpen() bool {
	return cb.State() == StateOpen
}

// State returns the current effective state, accounting for elapsed open cooldowns.
func (cb *CircuitBreaker) State() BreakerState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateOpen && !cb.now().Before(cb.openUntil) {
		return StateHalfOpen
	}
	return cb.state
}
