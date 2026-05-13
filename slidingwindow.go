package middleware

import (
	"net/http"
	"sync"
	"time"
)

type SlidingWindowLimiter struct {
	handler      http.Handler
	windowSize   time.Duration
	maxRequests  int
	requests     map[string][]time.Time
	mu           sync.RWMutex
	totalReq     int64
	allowedReq   int64
	blockedReq   int64
}

type SlidingWindowStats struct {
	WindowSize   time.Duration
	MaxRequests  int
	TotalReq     int64
	AllowedReq   int64
	BlockedReq   int64
	KeyCount     int
}

func NewSlidingWindowLimiter(windowSize time.Duration, maxRequests int) *SlidingWindowLimiter {
	return &SlidingWindowLimiter{
		windowSize:  windowSize,
		maxRequests: maxRequests,
		requests:    make(map[string][]time.Time),
	}
}

func (sw *SlidingWindowLimiter) getKey(r *http.Request) string {
	return r.RemoteAddr
}

func (sw *SlidingWindowLimiter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := sw.getKey(r)
	now := time.Now()

	sw.mu.Lock()
	sw.totalReq++

	timestamps, exists := sw.requests[key]
	if !exists {
		timestamps = []time.Time{}
	}

	cutoff := now.Add(-sw.windowSize)
	valid := []time.Time{}
	for _, t := range timestamps {
		if t.After(cutoff) {
			valid = append(valid, t)
		}
	}

	if len(valid) >= sw.maxRequests {
		sw.blockedReq++
		sw.requests[key] = valid
		sw.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
		return
	}

	valid = append(valid, now)
	sw.requests[key] = valid
	sw.allowedReq++
	sw.mu.Unlock()

	sw.handler.ServeHTTP(w, r)
}

func (sw *SlidingWindowLimiter) Wrap(handler http.Handler) http.Handler {
	sw.handler = handler
	return sw
}

func (sw *SlidingWindowLimiter) Stats() SlidingWindowStats {
	sw.mu.RLock()
	defer sw.mu.RUnlock()

	return SlidingWindowStats{
		WindowSize:  sw.windowSize,
		MaxRequests: sw.maxRequests,
		TotalReq:    sw.totalReq,
		AllowedReq:  sw.allowedReq,
		BlockedReq:  sw.blockedReq,
		KeyCount:    len(sw.requests),
	}
}

func SlidingWindowLimit(sw *SlidingWindowLimiter) Middleware {
	return func(next http.Handler) http.Handler {
		return sw.Wrap(next)
	}
}
