package objectstore_test

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/objectstore"
)

const (
	signature  = "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4"
	credential = "minioadmin/20260813/us-east-1/s3/aws4_request"
)

func presignedURL() string {
	query := url.Values{
		"X-Amz-Algorithm":     {"AWS4-HMAC-SHA256"},
		"X-Amz-Credential":    {credential},
		"X-Amz-Date":          {"20260813T100000Z"},
		"X-Amz-Expires":       {"900"},
		"X-Amz-SignedHeaders": {"host"},
		"X-Amz-Signature":     {signature},
	}
	return "http://minio:9000/payloads/2026/08/13/018f4a2e.jpg?" + query.Encode()
}

// The redacted URL must stay useful for debugging — path, expiry and a stub
// of the signature survive — while losing everything that would let whoever
// reads the log download the object (CLAUDE.md invariant 10).
func TestRedactPresignedKeepsContextAndDropsSecrets(t *testing.T) {
	redacted := objectstore.RedactPresigned(presignedURL())

	assert.NotContains(t, redacted, signature)
	assert.NotContains(t, redacted, credential)

	parsed, err := url.Parse(redacted)
	require.NoError(t, err)

	assert.Equal(t, "minio:9000", parsed.Host)
	assert.Equal(t, "/payloads/2026/08/13/018f4a2e.jpg", parsed.Path)

	query := parsed.Query()
	assert.Equal(t, "900", query.Get("X-Amz-Expires"))
	assert.Equal(t, "20260813T100000Z", query.Get("X-Amz-Date"))
	assert.Equal(t, signature[:8]+"...", query.Get("X-Amz-Signature"))
	assert.Equal(t, credential[:8]+"...", query.Get("X-Amz-Credential"))
}

func TestRedactPresignedEdgeCases(t *testing.T) {
	t.Run("unsigned url passes through", func(t *testing.T) {
		const plain = "http://minio:9000/payloads/2026/08/13/018f4a2e.jpg"

		assert.Equal(t, plain, objectstore.RedactPresigned(plain))
	})

	t.Run("unparsable url is dropped whole", func(t *testing.T) {
		redacted := objectstore.RedactPresigned("http://minio:9000/%zz?X-Amz-Signature=" + signature)

		assert.Equal(t, "<redacted>", redacted)
		assert.NotContains(t, redacted, signature)
	})

	t.Run("empty url", func(t *testing.T) {
		assert.Empty(t, objectstore.RedactPresigned(""))
	})

	t.Run("short signature is not padded", func(t *testing.T) {
		redacted := objectstore.RedactPresigned("http://minio:9000/o?X-Amz-Signature=abc")

		assert.Contains(t, redacted, "X-Amz-Signature=abc...")
	})

	t.Run("v2 style parameters", func(t *testing.T) {
		redacted := objectstore.RedactPresigned(
			"http://minio:9000/o?AWSAccessKeyId=minioadmin&Expires=900&Signature=" + signature)

		assert.NotContains(t, redacted, signature)
		assert.Contains(t, redacted, "Expires=900")
	})

	t.Run("userinfo credentials are stripped", func(t *testing.T) {
		redacted := objectstore.RedactPresigned("http://minioadmin:minioadmin@minio:9000/payloads/obj")

		assert.NotContains(t, redacted, "minioadmin:minioadmin")
		assert.Contains(t, redacted, "minioadmin@minio:9000")
	})
}
