package middleware

import (
	"errors"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"

	"github.com/oooiik/payload-service/internal/config"
)

// Rate limit response headers. Retry-After is the standard one; the
// X-RateLimit-* family is the de facto convention clients look for.
const (
	headerRetryAfter     = "Retry-After"
	headerRateLimit      = "X-RateLimit-Limit"
	headerRateRemaining  = "X-RateLimit-Remaining"
	headerRateLimitReset = "X-RateLimit-Reset"
)

// ErrRateLimited is what a throttled request fails with. It is not a domain
// error: throttling is a property of this deployment's HTTP edge, not of the
// business rules, so the classifier maps it on its own.
var ErrRateLimited = errors.New("rate limit exceeded, retry after the interval in the Retry-After header")

// RateLimiter is a per-IP token bucket (SYSTEM_DESIGN.md 6.6).
//
// It is in-memory and therefore per-pod: with N replicas the effective limit
// is N times the configured one. That is the documented trade-off of ADR-0007
// — the alternative, a shared counter in Redis, buys accuracy with a network
// hop on every request and a new dependency in the critical path.
type RateLimiter struct {
	limit rate.Limit
	burst int
	ttl   time.Duration

	mu      sync.Mutex
	buckets map[string]*bucket

	// lastSweep bounds how often the eviction scan runs, so a burst of
	// distinct clients does not turn every request into a full map walk.
	lastSweep time.Time

	now func() time.Time
}

// bucket is one client's allowance together with the time it was last used,
// which is what makes eviction possible.
type bucket struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

// NewRateLimiter builds a limiter of rps requests per second with the given
// burst, forgetting a client that has been idle for ttl.
func NewRateLimiter(rps, burst int, ttl time.Duration) *RateLimiter {
	return &RateLimiter{
		limit:   rate.Limit(rps),
		burst:   burst,
		ttl:     ttl,
		buckets: make(map[string]*bucket),
		now:     time.Now,
	}
}

// NewGlobalRateLimiter builds the limiter guarding every endpoint.
func NewGlobalRateLimiter(cfg config.RateLimitConfig) *RateLimiter {
	return NewRateLimiter(cfg.RPS, cfg.Burst, cfg.IdleTTL)
}

// NewCreateRateLimiter builds the stricter limiter guarding POST /jobs, which
// costs an upload, a database write and a publish per request.
func NewCreateRateLimiter(cfg config.RateLimitConfig) *RateLimiter {
	return NewRateLimiter(cfg.CreateRPS, cfg.CreateBurst, cfg.IdleTTL)
}

// Middleware enforces the limit, keyed by client IP. Gin resolves the IP
// through the configured trusted proxies, so an X-Forwarded-For header only
// counts when it comes from one.
func (l *RateLimiter) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		allowed, retryAfter, remaining := l.allow(c.ClientIP())

		c.Writer.Header().Set(headerRateLimit, strconv.Itoa(l.burst))
		c.Writer.Header().Set(headerRateRemaining, strconv.Itoa(remaining))

		if !allowed {
			seconds := int(math.Ceil(retryAfter.Seconds()))
			if seconds < 1 {
				seconds = 1
			}
			c.Writer.Header().Set(headerRetryAfter, strconv.Itoa(seconds))
			c.Writer.Header().Set(headerRateLimitReset, strconv.Itoa(seconds))
			Fail(c, ErrRateLimited)
			return
		}

		c.Next()
	}
}

// allow takes a token for key and reports whether the request may proceed,
// how long the client should wait if not, and how much of the burst is left.
func (l *RateLimiter) allow(key string) (allowed bool, retryAfter time.Duration, remaining int) {
	now := l.now()

	l.mu.Lock()
	l.sweep(now)

	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{limiter: rate.NewLimiter(l.limit, l.burst)}
		l.buckets[key] = b
	}
	b.lastSeen = now
	limiter := b.limiter
	l.mu.Unlock()

	// Reserve rather than Allow: a refused reservation still knows when the
	// next token arrives, which is what Retry-After needs. Cancelling it puts
	// the token back for whoever asks next.
	reservation := limiter.ReserveN(now, 1)
	if !reservation.OK() {
		return false, time.Second, 0
	}
	if delay := reservation.DelayFrom(now); delay > 0 {
		reservation.CancelAt(now)
		return false, delay, 0
	}

	return true, 0, int(limiter.TokensAt(now))
}

// sweep drops clients that have been idle longer than the TTL. Without it the
// map grows with every distinct source address the service ever sees.
func (l *RateLimiter) sweep(now time.Time) {
	if now.Sub(l.lastSweep) < l.ttl {
		return
	}
	l.lastSweep = now

	for key, b := range l.buckets {
		if now.Sub(b.lastSeen) > l.ttl {
			delete(l.buckets, key)
		}
	}
}

// Size reports how many clients are currently tracked. It exists for the
// tests that assert the map does not grow without bound.
func (l *RateLimiter) Size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}
