//go:build integration

package objectstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/objectstore"
	"github.com/oooiik/payload-service/internal/testsupport"
)

// partSize is the upload part size the tests run with — the smallest S3
// allows, so the memory ceiling of a streaming upload is easy to observe.
const partSize = 5 * 1024 * 1024

// testS3 points at the container shared by every test in this package.
var testS3 config.S3Config

func TestMain(m *testing.M) {
	ctx := context.Background()

	minio, stop, err := testsupport.StartMinIO(ctx)
	if err != nil {
		log.Fatalf("start minio: %v", err)
	}

	testS3 = config.S3Config{
		Endpoint:   minio.Endpoint,
		AccessKey:  minio.AccessKey,
		SecretKey:  minio.SecretKey,
		Bucket:     "payloads-test",
		Region:     "us-east-1",
		UseSSL:     false,
		PresignTTL: 15 * time.Minute,
		PartSize:   partSize,
	}

	code := m.Run()

	stop()
	os.Exit(code)
}

// newStore returns a client over a bucket that is guaranteed to exist.
func newStore(t *testing.T) *objectstore.Client {
	t.Helper()

	store, err := objectstore.New(t.Context(), testS3, nil)
	require.NoError(t, err)
	require.NoError(t, store.EnsureBucket(t.Context()))
	return store
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Every replica calls EnsureBucket on startup, so it has to survive both an
// existing bucket and a concurrent creator.
func TestEnsureBucketIsIdempotent(t *testing.T) {
	store, err := objectstore.New(t.Context(), testS3, nil)
	require.NoError(t, err)

	require.NoError(t, store.EnsureBucket(t.Context()))
	require.NoError(t, store.EnsureBucket(t.Context()))

	assert.NoError(t, store.Ping(t.Context()))
}

func TestPutStoresPayloadAndChecksum(t *testing.T) {
	store := newStore(t)
	content := []byte("полезная нагрузка для обработки")
	key := objectstore.NewObjectKey(time.Now(), "text/plain")

	result, err := store.Put(t.Context(), key, bytes.NewReader(content), int64(len(content)), "text/plain")
	require.NoError(t, err)

	assert.Equal(t, key, result.Key)
	assert.Equal(t, int64(len(content)), result.SizeBytes)
	assert.Equal(t, sha256Hex(content), result.ChecksumSHA256)
	assert.NotEmpty(t, result.ETag)

	info, err := store.Stat(t.Context(), key)
	require.NoError(t, err)
	assert.Equal(t, key, info.Key)
	assert.Equal(t, int64(len(content)), info.SizeBytes)
	assert.Equal(t, "text/plain", info.ContentType)
	assert.WithinDuration(t, time.Now(), info.LastModified, time.Minute)
}

// The API reads the upload through a multipart reader and cannot know its
// length in advance, so size = -1 has to work just as well.
func TestPutWithUnknownSize(t *testing.T) {
	store := newStore(t)
	content := bytes.Repeat([]byte("payload"), 1024)
	key := objectstore.NewObjectKey(time.Now(), "application/pdf")

	result, err := store.Put(t.Context(), key, iotest(content), -1, "application/pdf")
	require.NoError(t, err)

	assert.Equal(t, int64(len(content)), result.SizeBytes)
	assert.Equal(t, sha256Hex(content), result.ChecksumSHA256)
}

// iotest hides the concrete type of the reader, so the client cannot learn
// the payload length from it and really takes the unknown-size path.
func iotest(b []byte) io.Reader {
	return struct{ io.Reader }{bytes.NewReader(b)}
}

func TestPresignReturnsWorkingDownloadURL(t *testing.T) {
	store := newStore(t)
	content := []byte("содержимое файла")
	key := objectstore.NewObjectKey(time.Now(), "text/plain")

	_, err := store.Put(t.Context(), key, bytes.NewReader(content), int64(len(content)), "text/plain")
	require.NoError(t, err)

	downloadURL, err := store.Presign(t.Context(), key)
	require.NoError(t, err)
	assert.Contains(t, downloadURL, key)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, downloadURL, nil)
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	downloaded, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, content, downloaded)

	// A real signature must not survive redaction — the unit tests check the
	// shape, this checks it against what the server actually produces.
	parsed, err := url.Parse(downloadURL)
	require.NoError(t, err)
	gotSignature := parsed.Query().Get("X-Amz-Signature")
	require.NotEmpty(t, gotSignature)
	assert.NotContains(t, objectstore.RedactPresigned(downloadURL), gotSignature)
}

// A public endpoint changes the host of the signed URL: presigned links are
// meant for the client, which does not resolve in-cluster names.
func TestPresignUsesPublicEndpoint(t *testing.T) {
	cfg := testS3
	cfg.PublicEndpoint = "files.example.com"

	store, err := objectstore.New(t.Context(), cfg, nil)
	require.NoError(t, err)

	url, err := store.Presign(t.Context(), "payloads/2026/08/13/object.bin")
	require.NoError(t, err)

	assert.Contains(t, url, "files.example.com")
	assert.NotContains(t, url, cfg.Endpoint)
}

// Delete backs the compensating action of the create flow: upload succeeded,
// insert failed. It must therefore be safe to call twice and on a key that
// was never stored.
func TestDeleteIsIdempotent(t *testing.T) {
	store := newStore(t)
	key := objectstore.NewObjectKey(time.Now(), "image/png")

	_, err := store.Put(t.Context(), key, bytes.NewReader([]byte("png")), 3, "image/png")
	require.NoError(t, err)

	require.NoError(t, store.Delete(t.Context(), key))
	require.NoError(t, store.Delete(t.Context(), key))
	assert.NoError(t, store.Delete(t.Context(), "payloads/2026/08/13/never-stored.bin"))

	_, err = store.Stat(t.Context(), key)
	assert.ErrorIs(t, err, domain.ErrNotFound)
}

func TestStatMissingObjectMapsToDomainError(t *testing.T) {
	store := newStore(t)

	_, err := store.Stat(t.Context(), "payloads/2026/08/13/missing.bin")

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrNotFound)
}

// A 100 MB upload must stream: the client may hold one part at a time, not
// the payload (CLAUDE.md — never buffer a file in memory).
func TestPutStreamsLargePayloadWithBoundedMemory(t *testing.T) {
	const payloadSize = 100 << 20

	store := newStore(t)
	key := objectstore.NewObjectKey(time.Now(), "video/mp4")

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	peak := watchHeap(t)

	result, err := store.Put(t.Context(), key,
		io.LimitReader(patternReader{}, payloadSize), -1, "video/mp4")
	require.NoError(t, err)
	require.Equal(t, int64(payloadSize), result.SizeBytes)

	growth := int64(peak.Load()) - int64(before.HeapAlloc)
	t.Logf("heap peak grew by %d MiB while uploading %d MiB", growth>>20, payloadSize>>20)

	// Four parts' worth of headroom covers the client's own buffering and
	// the sampler's granularity, and is still far below the payload.
	assert.Less(t, growth, int64(4*partSize),
		"upload buffered more than %d MiB — it is not streaming", 4*partSize>>20)

	info, err := store.Stat(t.Context(), key)
	require.NoError(t, err)
	assert.Equal(t, int64(payloadSize), info.SizeBytes)
}

// watchHeap samples the heap until the test ends and returns the highest
// value seen. Sampling beats a single reading after the fact: the peak of a
// streaming upload is gone by the time it returns.
func watchHeap(t *testing.T) *atomic.Uint64 {
	t.Helper()

	var peak atomic.Uint64
	done := make(chan struct{})
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				if stats.HeapAlloc > peak.Load() {
					peak.Store(stats.HeapAlloc)
				}
			}
		}
	}()

	t.Cleanup(func() {
		close(done)
		<-stopped
	})
	return &peak
}

// patternReader produces an endless deterministic stream without allocating
// per read, so the test's own source cannot be what consumes the memory.
type patternReader struct{}

func (patternReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(i)
	}
	return len(p), nil
}
