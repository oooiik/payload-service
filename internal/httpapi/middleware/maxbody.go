package middleware

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/oooiik/payload-service/internal/domain"
)

// MaxBody caps the request body at MAX_UPLOAD_BYTES.
//
// The check happens twice on purpose. An announced Content-Length over the
// limit is refused before a single byte is read — the cheapest possible
// answer to an oversized upload. A body without a length, or one lying about
// it, is cut off by http.MaxBytesReader while it streams, which is what keeps
// a chunked upload from filling the pod's memory.
func MaxBody(limit int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.ContentLength > limit {
			Fail(c, fmt.Errorf("request body of %d bytes exceeds the limit of %d: %w",
				c.Request.ContentLength, limit, domain.ErrPayloadTooLarge))
			return
		}

		if c.Request.Body != nil {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		}
		c.Next()
	}
}

// TranslateBodyError turns a read failure into the domain vocabulary. The
// size limit is enforced deep inside a streaming read, far from the handler,
// and only this translation lets the API answer 413 instead of 500.
func TranslateBodyError(limit int64, err error) error {
	if err == nil {
		return nil
	}

	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return fmt.Errorf("request body exceeds the limit of %d bytes: %w", limit, domain.ErrPayloadTooLarge)
	}
	return err
}
