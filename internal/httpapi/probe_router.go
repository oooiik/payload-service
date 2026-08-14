package httpapi

import (
	"log/slog"

	"github.com/gin-gonic/gin"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/httpapi/handler"
	"github.com/oooiik/payload-service/internal/httpapi/middleware"
	"github.com/oooiik/payload-service/internal/observability"
)

// ProbeDeps is everything the worker's operational listener needs.
type ProbeDeps struct {
	Config config.Config
	Logger *slog.Logger
	// Telemetry backs GET /metrics. The worker records no HTTP signals of its
	// own — it serves no business API — so it needs the registry, not the
	// instruments.
	Telemetry *observability.Telemetry
	Health    *handler.Health
}

// NewProbeRouter builds the operational-only listener of the worker: the
// probes of SYSTEM_DESIGN.md 9.6 and the Prometheus scrape, and nothing else.
//
// The worker serves no business API, so none of the API middleware applies —
// no rate limiting, no body limit, no CORS, and no request logging either,
// since these three routes are the ones the API deliberately keeps out of its
// log. What it does share is the readiness logic itself: the same
// handler.Health checks the same dependencies in both binaries, so a change to
// what "ready" means cannot drift between them.
func NewProbeRouter(deps ProbeDeps) *gin.Engine {
	if deps.Config.App.Env == config.EnvProd {
		gin.SetMode(gin.ReleaseMode)
	}

	engine := gin.New()
	engine.Use(middleware.Recovery(deps.Logger, deps.Config.HTTP.ProblemBaseURL))

	engine.GET(PathHealthz, deps.Health.Healthz)
	engine.GET(PathReadyz, deps.Health.Readyz)
	engine.GET(PathMetrics, gin.WrapH(deps.Telemetry.Handler()))

	return engine
}
