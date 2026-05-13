package middleware

import (
	"context"
	"net/http"
	"sync"
	"time"
)

type RateLimitDimension string

const (
	DimensionIP     RateLimitDimension = "ip"
	DimensionRoute  RateLimitDimension = "route"
	DimensionUserID RateLimitDimension = "userid"
)

type TokenBucket struct {
	tokens     float64
	capacity   int
	rate       float64
	lastUpdate time.Time
	mu         sync.Mutex
}

type bucketEntry struct {
	bucket     *TokenBucket
	lastAccess time.Time
}

type RateLimiter struct {
	handler     http.Handler
	dimension   RateLimitDimension
	buckets     map[string]*bucketEntry
	rate        float64
	capacity    int
	mu          sync.RWMutex
	totalReq    int64
	allowedReq  int64
	blockedReq  int64
	ctx         context.Context
	cancel      context.CancelFunc
}

type RateLimiterStats struct {
	Rate       float64
	Capacity   int
	Dimension  RateLimitDimension
	TotalReq   int64
	AllowedReq int64
	BlockedReq int64
	BucketCount int
}

func NewTokenBucket(rate float64, capacity int) *TokenBucket {
	return &TokenBucket{
		tokens:     float64(capacity),
		capacity:   capacity,
		rate:       rate,
		lastUpdate: time.Now(),
	}
}

func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(tb.lastUpdate).Seconds()
	tb.tokens += elapsed * tb.rate
	if tb.tokens > float64(tb.capacity) {
		tb.tokens = float64(tb.capacity)
	}
	tb.lastUpdate = now

	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}

func NewRateLimiter(rate float64, capacity int) *RateLimiter {
	ctx, cancel := context.WithCancel(context.Background())
	rl := &RateLimiter{
		dimension: DimensionIP,
		buckets:   make(map[string]*bucketEntry),
		rate:      rate,
		capacity:  capacity,
		ctx:       ctx,
		cancel:    cancel,
	}
	go rl.cleanupLoop()
	return rl
}

func (rl *RateLimiter) Stop() {
	rl.cancel()
}

func (rl *RateLimiter) cleanupLoop() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-rl.ctx.Done():
			return
		case <-ticker.C:
			rl.cleanup()
		}
	}
}

func (rl *RateLimiter) cleanup() {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	cutoff := time.Now().Add(-5 * time.Minute)
	for key, entry := range rl.buckets {
		if entry.lastAccess.Before(cutoff) {
			delete(rl.buckets, key)
		}
	}
}

func (rl *RateLimiter) WithDimension(dim RateLimitDimension) *RateLimiter {
	rl.dimension = dim
	return rl
}

func (rl *RateLimiter) getKey(r *http.Request) string {
	switch rl.dimension {
	case DimensionIP:
		return r.RemoteAddr
	case DimensionRoute:
		return r.URL.Path
	case DimensionUserID:
		return r.Header.Get("X-User-ID")
	default:
		return r.RemoteAddr
	}
}

func (rl *RateLimiter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := rl.getKey(r)
	now := time.Now()

	rl.mu.RLock()
	entry, exists := rl.buckets[key]
	rl.mu.RUnlock()

	if !exists {
		rl.mu.Lock()
		entry, exists = rl.buckets[key]
		if !exists {
			entry = &bucketEntry{
				bucket:     NewTokenBucket(rl.rate, rl.capacity),
				lastAccess: now,
			}
			rl.buckets[key] = entry
		}
		rl.mu.Unlock()
	}

	rl.mu.Lock()
	entry.lastAccess = now
	rl.totalReq++
	rl.mu.Unlock()

	if entry.bucket.Allow() {
		rl.mu.Lock()
		rl.allowedReq++
		rl.mu.Unlock()
		rl.handler.ServeHTTP(w, r)
	} else {
		rl.mu.Lock()
		rl.blockedReq++
		rl.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
	}
}

func (rl *RateLimiter) Wrap(handler http.Handler) http.Handler {
	rl.handler = handler
	return rl
}

func (rl *RateLimiter) Stats() RateLimiterStats {
	rl.mu.RLock()
	defer rl.mu.RUnlock()

	return RateLimiterStats{
		Rate:        rl.rate,
		Capacity:    rl.capacity,
		Dimension:   rl.dimension,
		TotalReq:    rl.totalReq,
		AllowedReq:  rl.allowedReq,
		BlockedReq:  rl.blockedReq,
		BucketCount: len(rl.buckets),
	}
}

func RateLimit(rl *RateLimiter) Middleware {
	return func(next http.Handler) http.Handler {
		return rl.Wrap(next)
	}
}
