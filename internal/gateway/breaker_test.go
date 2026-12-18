package gateway

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCircuitBreakerStateTransitions(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cb := NewCircuitBreaker(2, 10*time.Second)
	cb.now = func() time.Time { return now }

	if cb.State() != StateClosed || cb.IsOpen() {
		t.Fatalf("expected initial Closed state")
	}

	if tripped := cb.RecordFailure(); tripped {
		t.Fatalf("expected first failure not to trip threshold 2")
	}
	if tripped := cb.RecordFailure(); !tripped {
		t.Fatalf("expected second failure to trip breaker")
	}
	if cb.State() != StateOpen || !cb.IsOpen() {
		t.Fatalf("expected Open state after trip")
	}
	if allowed, _ := cb.Acquire(); allowed {
		t.Fatalf("expected Acquire to reject while Open")
	}

	// Advance past resetTimeout -> transitions to Half-Open and grants single probe.
	now = now.Add(11 * time.Second)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected effective HalfOpen state after reset timeout")
	}
	allowed, isProbe := cb.Acquire()
	if !allowed || !isProbe {
		t.Fatalf("expected single HalfOpen probe to be allowed")
	}
	if allowed2, _ := cb.Acquire(); allowed2 {
		t.Fatalf("expected second concurrent HalfOpen caller to be denied while probe is in flight")
	}

	// Canceling the probe frees the slot without tripping or closing.
	cb.CancelProbe()
	if !cb.CanAttempt() {
		t.Fatalf("expected CanAttempt true after CancelProbe")
	}

	// Re-acquire and fail -> re-opens circuit immediately.
	allowed, isProbe = cb.Acquire()
	if !allowed || !isProbe {
		t.Fatalf("expected probe after CancelProbe")
	}
	if tripped := cb.RecordFailure(); !tripped {
		t.Fatalf("expected failed HalfOpen probe to re-open circuit")
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected Open state after failed probe")
	}

	// Advance past resetTimeout and succeed -> returns to Closed.
	now = now.Add(11 * time.Second)
	allowed, isProbe = cb.Acquire()
	if !allowed || !isProbe {
		t.Fatalf("expected probe after second cooldown")
	}
	cb.RecordSuccess()
	if cb.State() != StateClosed || cb.IsOpen() {
		t.Fatalf("expected Closed state after probe success")
	}
}

func TestCircuitBreakerHalfOpenSingleProbeConcurrency(t *testing.T) {
	var currentUnixNano atomic.Int64
	currentUnixNano.Store(time.Unix(1_700_000_000, 0).UnixNano())

	cb := NewCircuitBreaker(1, 5*time.Second)
	cb.now = func() time.Time { return time.Unix(0, currentUnixNano.Load()) }

	if !cb.RecordFailure() {
		t.Fatal("expected breaker to open")
	}
	// Expire cooldown so all goroutines race at Half-Open boundary.
	currentUnixNano.Add(int64(6 * time.Second))

	const workers = 32
	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	done.Add(workers)

	var probes atomic.Int32
	var allowedCount atomic.Int32

	for range workers {
		go func() {
			defer done.Done()
			start.Wait()
			allowed, isProbe := cb.Acquire()
			if allowed {
				allowedCount.Add(1)
			}
			if isProbe {
				probes.Add(1)
			}
		}()
	}

	start.Done()
	done.Wait()

	if probes.Load() != 1 || allowedCount.Load() != 1 {
		t.Fatalf("expected exactly 1 half-open probe under concurrency, got allowed=%d probes=%d",
			allowedCount.Load(), probes.Load())
	}

	cb.RecordSuccess()
	if cb.State() != StateClosed {
		t.Fatalf("expected Closed state after probe success")
	}
}

func TestCircuitBreakerConcurrentStressRace(t *testing.T) {
	cb := NewCircuitBreaker(3, 5*time.Millisecond)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 100 {
				_ = cb.CanAttempt()
				_ = cb.State()
				_ = cb.IsOpen()
				allowed, isProbe := cb.Acquire()
				if !allowed {
					time.Sleep(time.Millisecond)
					continue
				}
				switch (id + j) % 4 {
				case 0:
					cb.RecordFailure()
				case 1:
					if isProbe {
						cb.CancelProbe()
					} else {
						cb.RecordSuccess()
					}
				default:
					cb.RecordSuccess()
				}
			}
		}(i)
	}
	wg.Wait()
}
