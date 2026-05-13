package middleware

import (
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type CircuitBreaker struct {
	handler           http.Handler
	state             CircuitBreakerState
	failureThreshold  int
	resetTimeout      time.Duration
	failureCount      int
	lastFailureTime   time.Time
	probeInFlight     int32
	mu                sync.RWMutex
	totalReq          int64
	successReq        int64
	failureReq        int64
	rejectedReq       int64
}

type CircuitBreakerStats struct {
	State            CircuitBreakerState
	FailureThreshold int
	ResetTimeout     time.Duration
	FailureCount     int
	TotalReq         int64
	SuccessReq       int64
	FailureReq       int64
	RejectedReq      int64
}

func NewCircuitBreaker(failureThreshold int, resetTimeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		state:            StateClosed,
		failureThreshold: failureThreshold,
		resetTimeout:     resetTimeout,
	}
}

type responseRecorder struct {
	http.ResponseWriter
	statusCode int
}

func newResponseRecorder(w http.ResponseWriter) *responseRecorder {
	return &responseRecorder{w, http.StatusOK}
}

func (rr *responseRecorder) WriteHeader(code int) {
	rr.statusCode = code
	rr.ResponseWriter.WriteHeader(code)
}

func (cb *CircuitBreaker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cb.mu.Lock()

	now := time.Now()

	if cb.state == StateOpen {
		if now.Sub(cb.lastFailureTime) >= cb.resetTimeout {
			cb.state = StateHalfOpen
			cb.failureCount = 0
			atomic.StoreInt32(&cb.probeInFlight, 0)
		} else {
			cb.rejectedReq++
			cb.mu.Unlock()
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
	}

	if cb.state == StateHalfOpen {
		if !atomic.CompareAndSwapInt32(&cb.probeInFlight, 0, 1) {
			cb.rejectedReq++
			cb.mu.Unlock()
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
	}

	cb.totalReq++
	cb.mu.Unlock()

	rr := newResponseRecorder(w)
	cb.handler.ServeHTTP(rr, r)

	cb.mu.Lock()
	defer cb.mu.Unlock()

	isFailure := rr.statusCode >= http.StatusInternalServerError

	if cb.state == StateHalfOpen {
		atomic.StoreInt32(&cb.probeInFlight, 0)
		if isFailure {
			cb.state = StateOpen
			cb.lastFailureTime = now
			cb.failureReq++
		} else {
			cb.state = StateClosed
			cb.failureCount = 0
			cb.successReq++
		}
		return
	}

	if isFailure {
		cb.failureCount++
		cb.failureReq++
		cb.lastFailureTime = now
		if cb.failureCount >= cb.failureThreshold {
			cb.state = StateOpen
		}
	} else {
		cb.successReq++
		if cb.failureCount > 0 {
			cb.failureCount--
		}
	}
}

func (cb *CircuitBreaker) Wrap(handler http.Handler) http.Handler {
	cb.handler = handler
	return cb
}

func (cb *CircuitBreaker) Stats() CircuitBreakerStats {
	cb.mu.RLock()
	defer cb.mu.RUnlock()

	return CircuitBreakerStats{
		State:            cb.state,
		FailureThreshold: cb.failureThreshold,
		ResetTimeout:     cb.resetTimeout,
		FailureCount:     cb.failureCount,
		TotalReq:         cb.totalReq,
		SuccessReq:       cb.successReq,
		FailureReq:       cb.failureReq,
		RejectedReq:      cb.rejectedReq,
	}
}

func CircuitBreak(cb *CircuitBreaker) Middleware {
	return func(next http.Handler) http.Handler {
		return cb.Wrap(next)
	}
}
