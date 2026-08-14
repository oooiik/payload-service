package middleware

import (
	"time"

	"github.com/gin-gonic/gin"

	"github.com/oooiik/payload-service/internal/observability"
)

// Metrics records the RED signals of every request: rate, errors and
// duration (SYSTEM_DESIGN.md 9.3).
func Metrics(m *observability.Metrics) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		m.ObserveHTTP(
			c.Request.Context(),
			c.Request.Method,
			routeOf(c),
			c.Writer.Status(),
			time.Since(start),
			// ContentLength is what the client announced. The bytes actually
			// read are counted by the object store; here the announcement is
			// the useful number, since it is known before the body is read.
			c.Request.ContentLength,
		)
	}
}
