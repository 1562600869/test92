package middleware

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestTokenBucket_Basic(t *testing.T) {
	tb := NewTokenBucket(10, 5)
	
	for i := 0; i < 5; i++ {
		if !tb.Allow() {
			t.Errorf("Expected request %d to be allowed", i+1)
		}
	}
	
	if tb.Allow() {
		t.Error("Expected 6th request to be blocked")
	}
}

func TestTokenBucket_Concurrency(t *testing.T) {
	tb := NewTokenBucket(100, 100)
	var wg sync.WaitGroup
	var allowed, blocked int32
	var mu sync.Mutex

	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if tb.Allow() {
				mu.Lock()
				allowed++
				mu.Unlock()
			} else {
				mu.Lock()
				blocked++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	if allowed+blocked != 1000 {
		t.Errorf("Expected 1000 total requests, got %d allowed + %d blocked", allowed, blocked)
	}
}

func TestRateLimiter_IPDimension(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	rl := NewRateLimiter(10, 2).WithDimension(DimensionIP)
	rl.Wrap(handler)

	req1 := httptest.NewRequest("GET", "/test", nil)
	req1.RemoteAddr = "192.168.1.1:12345"
	
	req2 := httptest.NewRequest("GET", "/test", nil)
	req2.RemoteAddr = "192.168.1.2:12345"

	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		rl.ServeHTTP(w, req1)
		if w.Code != http.StatusOK {
			t.Errorf("Request %d from IP1 should be allowed", i+1)
		}
	}

	w := httptest.NewRecorder()
	rl.ServeHTTP(w, req1)
	if w.Code != http.StatusTooManyRequests {
		t.Error("3rd request from IP1 should be blocked")
	}

	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		rl.ServeHTTP(w, req2)
		if w.Code != http.StatusOK {
			t.Errorf("Request %d from IP2 should be allowed", i+1)
		}
	}

	stats := rl.Stats()
	if stats.TotalReq != 5 {
		t.Errorf("Expected 5 total requests, got %d", stats.TotalReq)
	}
	if stats.AllowedReq != 4 {
		t.Errorf("Expected 4 allowed requests, got %d", stats.AllowedReq)
	}
	if stats.BlockedReq != 1 {
		t.Errorf("Expected 1 blocked request, got %d", stats.BlockedReq)
	}
}

func TestRateLimiter_Concurrency(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	rl := NewRateLimiter(100, 10).WithDimension(DimensionIP)
	rl.Wrap(handler)

	var wg sync.WaitGroup
	numGoroutines := 100
	requestsPerGoroutine := 10

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < requestsPerGoroutine; j++ {
				req := httptest.NewRequest("GET", "/test", nil)
				req.RemoteAddr = "127.0.0.1:12345"
				w := httptest.NewRecorder()
				rl.ServeHTTP(w, req)
			}
		}(i)
	}

	wg.Wait()

	stats := rl.Stats()
	expectedTotal := int64(numGoroutines * requestsPerGoroutine)
	if stats.TotalReq != expectedTotal {
		t.Errorf("Expected %d total requests, got %d", expectedTotal, stats.TotalReq)
	}
}

func TestSlidingWindowLimiter_Basic(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	sw := NewSlidingWindowLimiter(time.Second, 2)
	sw.Wrap(handler)

	req := httptest.NewRequest("GET", "/test", nil)
	req.RemoteAddr = "127.0.0.1:12345"

	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		sw.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("Request %d should be allowed", i+1)
		}
	}

	w := httptest.NewRecorder()
	sw.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Error("3rd request should be blocked")
	}
}

func TestSlidingWindowLimiter_Concurrency(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	sw := NewSlidingWindowLimiter(10*time.Second, 100)
	sw.Wrap(handler)

	var wg sync.WaitGroup
	numGoroutines := 50
	requestsPerGoroutine := 10

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < requestsPerGoroutine; j++ {
				req := httptest.NewRequest("GET", "/test", nil)
				req.RemoteAddr = "127.0.0.1:12345"
				w := httptest.NewRecorder()
				sw.ServeHTTP(w, req)
			}
		}(i)
	}

	wg.Wait()

	stats := sw.Stats()
	expectedTotal := int64(numGoroutines * requestsPerGoroutine)
	if stats.TotalReq != expectedTotal {
		t.Errorf("Expected %d total requests, got %d", expectedTotal, stats.TotalReq)
	}
}

func TestCircuitBreaker_ClosedState(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	cb := NewCircuitBreaker(3, time.Second)
	cb.Wrap(handler)

	req := httptest.NewRequest("GET", "/test", nil)

	for i := 0; i < 10; i++ {
		w := httptest.NewRecorder()
		cb.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("Request %d should succeed in closed state", i+1)
		}
	}

	stats := cb.Stats()
	if stats.State != StateClosed {
		t.Errorf("Expected state Closed, got %v", stats.State)
	}
}

func TestCircuitBreaker_OpenState(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	cb := NewCircuitBreaker(2, time.Second)
	cb.Wrap(handler)

	req := httptest.NewRequest("GET", "/test", nil)

	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		cb.ServeHTTP(w, req)
		if w.Code != http.StatusInternalServerError {
			t.Errorf("Request %d should fail", i+1)
		}
	}

	w := httptest.NewRecorder()
	cb.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Error("Circuit should be open and return 503")
	}

	stats := cb.Stats()
	if stats.State != StateOpen {
		t.Errorf("Expected state Open, got %v", stats.State)
	}
}

func TestCircuitBreaker_Concurrency(t *testing.T) {
	successHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	cb := NewCircuitBreaker(5, time.Second)
	cb.Wrap(successHandler)

	var wg sync.WaitGroup
	numGoroutines := 50
	requestsPerGoroutine := 10

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < requestsPerGoroutine; j++ {
				req := httptest.NewRequest("GET", "/test", nil)
				w := httptest.NewRecorder()
				cb.ServeHTTP(w, req)
			}
		}(i)
	}

	wg.Wait()

	stats := cb.Stats()
	if stats.State != StateClosed {
		t.Errorf("Expected state Closed, got %v", stats.State)
	}
	if stats.RejectedReq != 0 {
		t.Errorf("Expected 0 rejected requests, got %d", stats.RejectedReq)
	}
}

func TestRetryMiddleware_Basic(t *testing.T) {
	attempts := 0
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
		} else {
			w.WriteHeader(http.StatusOK)
		}
	})

	rm := NewRetryMiddleware(3, []int{http.StatusInternalServerError})
	rm.Wrap(handler)

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	rm.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Code)
	}
	if attempts != 3 {
		t.Errorf("Expected 3 attempts, got %d", attempts)
	}
}

func TestRetryMiddleware_Exhausted(t *testing.T) {
	attempts := 0
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		w.WriteHeader(http.StatusInternalServerError)
	})

	rm := NewRetryMiddleware(2, []int{http.StatusInternalServerError})
	rm.Wrap(handler)

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	rm.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Errorf("Expected 500, got %d", w.Code)
	}
	if attempts != 3 {
		t.Errorf("Expected 3 attempts (1 + 2 retries), got %d", attempts)
	}
}

func TestRetryMiddleware_Concurrency(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	rm := NewRetryMiddleware(2, []int{http.StatusInternalServerError})
	rm.Wrap(handler)

	var wg sync.WaitGroup
	numGoroutines := 50
	requestsPerGoroutine := 10

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < requestsPerGoroutine; j++ {
				req := httptest.NewRequest("GET", "/test", nil)
				w := httptest.NewRecorder()
				rm.ServeHTTP(w, req)
			}
		}(i)
	}

	wg.Wait()

	stats := rm.Stats()
	expectedTotal := int64(numGoroutines * requestsPerGoroutine)
	if stats.TotalReq != expectedTotal {
		t.Errorf("Expected %d total requests, got %d", expectedTotal, stats.TotalReq)
	}
	if stats.FailureReq != 0 {
		t.Errorf("Expected 0 failed requests, got %d", stats.FailureReq)
	}
}

func TestMiddlewareChain(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	rl := NewRateLimiter(10, 10)
	cb := NewCircuitBreaker(3, time.Second)

	chain := RateLimit(rl)(CircuitBreak(cb)(handler))

	req := httptest.NewRequest("GET", "/test", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	w := httptest.NewRecorder()

	chain.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Code)
	}
}
