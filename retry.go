package middleware

import (
	"bytes"
	"io/ioutil"
	"net/http"
	"sync"
	"time"
)

type RetryMiddleware struct {
	handler     http.Handler
	maxRetries  int
	retryOn     []int
	mu          sync.RWMutex
	totalReq    int64
	retriedReq  int64
	successReq  int64
	failureReq  int64
}

type RetryStats struct {
	MaxRetries  int
	RetryOn     []int
	TotalReq    int64
	RetriedReq  int64
	SuccessReq  int64
	FailureReq  int64
}

func NewRetryMiddleware(maxRetries int, retryOn []int) *RetryMiddleware {
	return &RetryMiddleware{
		maxRetries: maxRetries,
		retryOn:    retryOn,
	}
}

func (rm *RetryMiddleware) shouldRetry(statusCode int) bool {
	for _, code := range rm.retryOn {
		if code == statusCode {
			return true
		}
	}
	return false
}

type bufferResponseWriter struct {
	http.ResponseWriter
	statusCode int
	body       *bytes.Buffer
}

func newBufferResponseWriter(w http.ResponseWriter) *bufferResponseWriter {
	return &bufferResponseWriter{
		ResponseWriter: w,
		statusCode:     http.StatusOK,
		body:           bytes.NewBuffer(nil),
	}
}

func (brw *bufferResponseWriter) WriteHeader(code int) {
	brw.statusCode = code
}

func (brw *bufferResponseWriter) Write(b []byte) (int, error) {
	return brw.body.Write(b)
}

func (brw *bufferResponseWriter) flush() {
	brw.ResponseWriter.WriteHeader(brw.statusCode)
	brw.ResponseWriter.Write(brw.body.Bytes())
}

func copyRequest(r *http.Request) *http.Request {
	bodyCopy := bytes.NewBuffer(nil)
	if r.Body != nil {
		bodyCopy.ReadFrom(r.Body)
		r.Body = ioutil.NopCloser(bytes.NewBuffer(bodyCopy.Bytes()))
	}

	newReq := r.Clone(r.Context())
	newReq.Body = ioutil.NopCloser(bytes.NewBuffer(bodyCopy.Bytes()))
	return newReq
}

func (rm *RetryMiddleware) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rm.mu.Lock()
	rm.totalReq++
	rm.mu.Unlock()

	var lastResp *bufferResponseWriter

	for attempt := 0; attempt <= rm.maxRetries; attempt++ {
		resp := newBufferResponseWriter(w)

		reqCopy := copyRequest(r)

		rm.handler.ServeHTTP(resp, reqCopy)

		if !rm.shouldRetry(resp.statusCode) {
			resp.flush()
			rm.mu.Lock()
			if attempt > 0 {
				rm.retriedReq++
			}
			rm.successReq++
			rm.mu.Unlock()
			return
		}

		lastResp = resp

		if attempt < rm.maxRetries {
			rm.mu.Lock()
			rm.retriedReq++
			rm.mu.Unlock()

			backoff := time.Duration(1<<uint(attempt)) * 100 * time.Millisecond
			time.Sleep(backoff)
		}
	}

	if lastResp != nil {
		lastResp.flush()
	}

	rm.mu.Lock()
	rm.failureReq++
	rm.mu.Unlock()
}

func (rm *RetryMiddleware) Wrap(handler http.Handler) http.Handler {
	rm.handler = handler
	return rm
}

func (rm *RetryMiddleware) Stats() RetryStats {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	retryOnCopy := make([]int, len(rm.retryOn))
	copy(retryOnCopy, rm.retryOn)

	return RetryStats{
		MaxRetries: rm.maxRetries,
		RetryOn:    retryOnCopy,
		TotalReq:   rm.totalReq,
		RetriedReq: rm.retriedReq,
		SuccessReq: rm.successReq,
		FailureReq: rm.failureReq,
	}
}

func Retry(rm *RetryMiddleware) Middleware {
	return func(next http.Handler) http.Handler {
		return rm.Wrap(next)
	}
}
