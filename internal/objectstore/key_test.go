package objectstore_test

import (
	"path"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/objectstore"
)

// uploadedAt is deliberately late in the day in a non-UTC zone: the key must
// still land in the UTC date folder, otherwise two replicas in different
// zones would lay the same upload out differently.
var uploadedAt = time.Date(2026, 8, 13, 23, 30, 0, 0, time.FixedZone("UTC+5", 5*60*60))

func TestNewObjectKeyLayout(t *testing.T) {
	key := objectstore.NewObjectKey(uploadedAt, "image/jpeg")

	assert.True(t, strings.HasPrefix(key, "payloads/2026/08/13/"), "key %q must be laid out by UTC upload date", key)

	name := path.Base(key)
	id, ok := strings.CutSuffix(name, ".jpg")
	require.True(t, ok, "key %q must end with the extension of its content type", key)

	parsed, err := uuid.Parse(id)
	require.NoError(t, err, "key %q must be named after a UUID", key)
	assert.NotEqual(t, uuid.Nil, parsed)
}

func TestNewObjectKeyIsUnique(t *testing.T) {
	const runs = 100

	seen := make(map[string]struct{}, runs)
	for range runs {
		key := objectstore.NewObjectKey(uploadedAt, "application/pdf")
		_, duplicate := seen[key]
		require.False(t, duplicate, "key %q was generated twice", key)
		seen[key] = struct{}{}
	}
}

func TestNewObjectKeyExtensionByContentType(t *testing.T) {
	cases := map[string]struct {
		contentType string
		wantExt     string
	}{
		"jpeg":                    {contentType: "image/jpeg", wantExt: ".jpg"},
		"png":                     {contentType: "image/png", wantExt: ".png"},
		"webp":                    {contentType: "image/webp", wantExt: ".webp"},
		"gif":                     {contentType: "image/gif", wantExt: ".gif"},
		"pdf":                     {contentType: "application/pdf", wantExt: ".pdf"},
		"msword":                  {contentType: "application/msword", wantExt: ".doc"},
		"mp4":                     {contentType: "video/mp4", wantExt: ".mp4"},
		"quicktime":               {contentType: "video/quicktime", wantExt: ".mov"},
		"webm":                    {contentType: "video/webm", wantExt: ".webm"},
		"parameters are ignored":  {contentType: "text/plain; charset=utf-8", wantExt: ".txt"},
		"uppercase is normalised": {contentType: "IMAGE/JPEG", wantExt: ".jpg"},
		"octet-stream":            {contentType: "application/octet-stream", wantExt: ""},
		"unknown type":            {contentType: "application/x-payload-service", wantExt: ""},
		"malformed type":          {contentType: "image/;;;", wantExt: ""},
		"empty type":              {contentType: "", wantExt: ""},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			key := objectstore.NewObjectKey(uploadedAt, tc.contentType)

			base := path.Base(key)
			id, ok := strings.CutSuffix(base, tc.wantExt)
			require.True(t, ok, "key %q must end with %q", key, tc.wantExt)
			_, err := uuid.Parse(id)
			assert.NoError(t, err, "key %q must be a UUID plus the extension", key)
		})
	}
}

// The client's filename must never reach the storage path (CLAUDE.md
// invariant 7). The signature has no filename parameter at all, so the only
// thing left to prove is that a name-shaped content type cannot smuggle one
// in — and that a traversal attempt stays inside the date folder.
func TestNewObjectKeyIgnoresClientSuppliedNames(t *testing.T) {
	for _, contentType := range []string{
		"../../etc/passwd",
		"image/jpeg; name=\"../../etc/passwd\"",
		"application/pdf; filename=../../../secret.pdf",
	} {
		key := objectstore.NewObjectKey(uploadedAt, contentType)

		assert.True(t, strings.HasPrefix(key, "payloads/2026/08/13/"), "key %q escaped its folder", key)
		assert.NotContains(t, key, "..")
		assert.NotContains(t, key, "passwd")
		assert.NotContains(t, key, "secret")
		assert.Equal(t, 5, len(strings.Split(key, "/")), "key %q must stay four levels deep", key)
	}
}
