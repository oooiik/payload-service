package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/httpapi/middleware"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	m.Run()
}

// newLimitedRouter wires a limiter in front of a trivial handler.
func newLimitedRouter(limiter *middleware.RateLimiter) *gin.Engine {
	engine := gin.New()
	engine.Use(middleware.ErrorHandler("https://errors.example.com"), limiter.Middleware())
	engine.GET("/", func(c *gin.Context) { c.Status(http.StatusOK) })
	return engine
}

// get sends one request from the given address.
func get(engine *gin.Engine, remoteAddr string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = remoteAddr
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)
	return rec
}

func TestRateLimiterAllowsTheBurstThenRefuses(t *testing.T) {
	engine := newLimitedRouter(middleware.NewRateLimiter(1, 3, time.Minute))

	for i := 0; i < 3; i++ {
		require.Equal(t, http.StatusOK, get(engine, "10.1.1.1:1234").Code, "burst request %d", i+1)
	}

	rec := get(engine, "10.1.1.1:1234")
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	// A throttled client is told when to come back, not just that it failed.
	assert.NotEmpty(t, rec.Header().Get("Retry-After"))
	assert.Equal(t, "3", rec.Header().Get("X-RateLimit-Limit"))
}

func TestRateLimiterKeepsClientsApart(t *testing.T) {
	engine := newLimitedRouter(middleware.NewRateLimiter(1, 1, time.Minute))

	require.Equal(t, http.StatusOK, get(engine, "10.1.1.1:1000").Code)
	require.Equal(t, http.StatusTooManyRequests, get(engine, "10.1.1.1:1000").Code)

	// One noisy client must not spend another's allowance.
	assert.Equal(t, http.StatusOK, get(engine, "10.2.2.2:1000").Code)
}

func TestRateLimiterRefillsOverTime(t *testing.T) {
	engine := newLimitedRouter(middleware.NewRateLimiter(100, 1, time.Minute))

	require.Equal(t, http.StatusOK, get(engine, "10.1.1.1:1000").Code)
	require.Equal(t, http.StatusTooManyRequests, get(engine, "10.1.1.1:1000").Code)

	// At 100 rps a token is back within a few milliseconds; polling for it
	// keeps the test off a fixed sleep.
	require.Eventually(t, func() bool {
		return get(engine, "10.1.1.1:1000").Code == http.StatusOK
	}, time.Second, 5*time.Millisecond)
}

func TestRateLimiterForgetsIdleClients(t *testing.T) {
	// A tiny TTL so the sweep runs within the test.
	limiter := middleware.NewRateLimiter(100, 10, 20*time.Millisecond)
	engine := newLimitedRouter(limiter)

	for i := 0; i < 5; i++ {
		get(engine, "10.1.1."+string(rune('1'+i))+":1000")
	}
	require.Positive(t, limiter.Size())

	// Without eviction the per-IP map would grow with every address the
	// service ever sees.
	require.Eventually(t, func() bool {
		get(engine, "10.9.9.9:1000")
		return limiter.Size() == 1
	}, time.Second, 10*time.Millisecond)
}
