package middleware

import (
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/oooiik/payload-service/internal/httpapi/dto"
)

// Recovery keeps a panic in one handler from taking the process down. It is
// the outermost middleware, so it also covers the ones installed after it.
//
// A broken client connection is not an incident: it surfaces as a panic from
// the writer, and there is nobody left to answer, so it is logged quietly and
// the chain is simply abandoned.
func Recovery(log *slog.Logger, problemBaseURI string) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}

			if isBrokenPipe(rec) {
				log.WarnContext(c.Request.Context(), "client closed the connection",
					slog.String("path", c.Request.URL.Path),
					slog.Any("error", rec))
				c.Abort()
				return
			}

			log.ErrorContext(c.Request.Context(), "panic recovered",
				slog.String("method", c.Request.Method),
				slog.String("path", c.Request.URL.Path),
				slog.Any("panic", rec),
				slog.String("stack", string(debug.Stack())),
			)

			if c.Writer.Written() {
				c.Abort()
				return
			}

			problem := dto.NewProblem(problemBaseURI, dto.ProblemInternal, http.StatusInternalServerError,
				"The request could not be processed. Quote the trace id when reporting this.")
			problem.Instance = c.Request.URL.Path
			problem.TraceID = traceIDOf(c)
			WriteProblem(c, problem)
			c.Abort()
		}()

		c.Next()
	}
}

// isBrokenPipe reports whether a recovered value is the network telling us
// the peer is gone.
func isBrokenPipe(rec any) bool {
	err, ok := rec.(error)
	if !ok {
		return false
	}

	var netErr *net.OpError
	if !errors.As(err, &netErr) {
		return false
	}

	var sysErr *os.SyscallError
	if !errors.As(netErr.Err, &sysErr) {
		return false
	}
	msg := strings.ToLower(sysErr.Error())
	return strings.Contains(msg, "broken pipe") || strings.Contains(msg, "connection reset by peer")
}
