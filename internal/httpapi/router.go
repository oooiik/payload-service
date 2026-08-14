// Package httpapi assembles the REST API: the middleware chain, the routes
// and the handlers behind them. It is the only package that knows about Gin.
package httpapi

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/httpapi/dto"
	"github.com/oooiik/payload-service/internal/httpapi/handler"
	"github.com/oooiik/payload-service/internal/httpapi/middleware"
	"github.com/oooiik/payload-service/internal/observability"
)

// BasePath is the API root every job endpoint hangs off.
const BasePath = "/api/v1"

// Operational endpoints, served outside the API root and outside the rate
// limiter: a probe or a scrape must never be throttled by client traffic.
const (
	PathHealthz = "/healthz"
	PathReadyz  = "/readyz"
	PathMetrics = "/metrics"
)

// Deps is everything the router needs. Building it is the binary's job.
type Deps struct {
	Config config.Config
	Logger *slog.Logger
	// Metrics is what the middleware records into; Telemetry owns the registry
	// those records are scraped from.
	Metrics   *observability.Metrics
	Telemetry *observability.Telemetry
	Jobs      *handler.Jobs
	Health    *handler.Health
}

// NewRouter builds the engine with the middleware chain of the phase 4 plan,
// in the order that matters:
//
//	recovery    — outermost, so it also covers the middleware below it
//	request_id  — every later record and response can be correlated
//	otelgin     — opens the server span the rest of the request runs in
//	trace       — keeps the trace id reachable while a panic unwinds
//	logging     — sees the final status, because it wraps everything after it
//	metrics     — same, for the RED signals
//	errors      — the single place a reported error becomes a response
//	cors        — answers preflights before anything reads a body
//	maxbody     — API routes only: caps what may be read
//	ratelimit   — API routes only: global bucket, plus a stricter one on POST
func NewRouter(deps Deps) (*gin.Engine, error) {
	cfg := deps.Config

	if cfg.App.Env == config.EnvProd {
		gin.SetMode(gin.ReleaseMode)
	}

	engine := gin.New()
	// Gin's own recovery and logger are replaced by ours; its writers are
	// pointed at the structured logger so a stray framework message still
	// lands in the log stream rather than on a bare stderr.
	engine.RedirectTrailingSlash = true
	engine.HandleMethodNotAllowed = true

	if err := engine.SetTrustedProxies(cfg.HTTP.TrustedProxies); err != nil {
		return nil, fmt.Errorf("httpapi: trusted proxies: %w", err)
	}

	problemBase := cfg.HTTP.ProblemBaseURL

	engine.Use(
		middleware.Recovery(deps.Logger, problemBase),
		middleware.RequestID(),
		otelgin.Middleware(cfg.OTel.ServiceName, otelgin.WithGinFilter(notOperational)),
		// Directly after tracing: otelgin drops the span from the request
		// context while a panic unwinds, and a 500 without a trace id is the
		// one response that most needs one.
		middleware.CaptureTrace(),
		middleware.Logging(deps.Logger, PathHealthz, PathReadyz, PathMetrics),
		middleware.Metrics(deps.Metrics),
		middleware.ErrorHandler(problemBase),
		middleware.CORS(cfg.CORS),
	)

	engine.GET(PathHealthz, deps.Health.Healthz)
	engine.GET(PathReadyz, deps.Health.Readyz)
	engine.GET(PathMetrics, gin.WrapH(deps.Telemetry.Handler()))

	api := engine.Group(BasePath,
		middleware.MaxBody(cfg.Limits.MaxUploadBytes),
		middleware.NewGlobalRateLimiter(cfg.RateLimit).Middleware(),
	)
	{
		createLimiter := middleware.NewCreateRateLimiter(cfg.RateLimit)
		api.POST("/jobs", createLimiter.Middleware(), deps.Jobs.Create)
		api.GET("/jobs", deps.Jobs.List)
		api.GET("/jobs/:id", deps.Jobs.GetByID)
		api.GET("/jobs/:id/download", deps.Jobs.Download)
		api.POST("/jobs/:id/retry", createLimiter.Middleware(), deps.Jobs.Retry)
	}

	engine.NoRoute(func(c *gin.Context) {
		middleware.Fail(c, fmt.Errorf("no route for %s %s: %w",
			c.Request.Method, c.Request.URL.Path, domain.ErrNotFound))
	})
	engine.NoMethod(func(c *gin.Context) {
		problem := dto.NewProblem(problemBase, dto.ProblemValidation, http.StatusMethodNotAllowed,
			fmt.Sprintf("%s is not allowed on %s", c.Request.Method, c.Request.URL.Path))
		problem.Instance = c.Request.URL.Path
		middleware.WriteProblem(c, problem)
		c.Abort()
	})

	return engine, nil
}

// notOperational keeps probes and scrapes out of the traces: they would
// outnumber the requests worth looking at by orders of magnitude.
func notOperational(c *gin.Context) bool {
	switch c.Request.URL.Path {
	case PathHealthz, PathReadyz, PathMetrics:
		return false
	default:
		return true
	}
}
