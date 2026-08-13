package middleware

import (
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/oooiik/payload-service/internal/config"
)

// CORS answers browser preflights and marks cross-origin responses, for the
// origins the configuration allows.
//
// The default is deny: with no origin configured the middleware adds no
// headers at all, so a browser refuses the response on its own
// (SYSTEM_DESIGN.md section 11). Non-browser clients are unaffected either
// way — CORS is enforced by the browser, never by the server.
func CORS(cfg config.CORSConfig) gin.HandlerFunc {
	allowAll := slices.Contains(cfg.AllowedOrigins, "*")
	methods := strings.Join(cfg.AllowedMethods, ", ")
	headers := strings.Join(cfg.AllowedHeaders, ", ")
	maxAge := strconv.Itoa(int(cfg.MaxAge.Seconds()))

	return func(c *gin.Context) {
		origin := c.GetHeader("Origin")
		if origin == "" || !cfg.Enabled() {
			c.Next()
			return
		}

		if !allowAll && !slices.Contains(cfg.AllowedOrigins, origin) {
			// An unknown origin is served as if CORS did not exist: no
			// headers, so the browser blocks the answer. A preflight has
			// nothing to answer with, so it ends here.
			if c.Request.Method == http.MethodOptions {
				c.AbortWithStatus(http.StatusForbidden)
				return
			}
			c.Next()
			return
		}

		header := c.Writer.Header()
		if allowAll {
			header.Set("Access-Control-Allow-Origin", "*")
		} else {
			header.Set("Access-Control-Allow-Origin", origin)
			// The answer depends on the request's Origin, so a shared cache
			// must not serve one origin's response to another.
			header.Add("Vary", "Origin")
		}
		header.Set("Access-Control-Expose-Headers", strings.Join([]string{
			RequestIDHeader, "X-Trace-Id", headerRetryAfter, headerRateLimit, headerRateRemaining,
		}, ", "))

		if c.Request.Method == http.MethodOptions {
			header.Set("Access-Control-Allow-Methods", methods)
			header.Set("Access-Control-Allow-Headers", headers)
			header.Set("Access-Control-Max-Age", maxAge)
			c.AbortWithStatus(http.StatusNoContent)
			return
		}

		c.Next()
	}
}
