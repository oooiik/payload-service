package objectstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/observability"
)

// tracerName identifies the instrumentation scope of the spans this package
// opens.
const tracerName = "github.com/oooiik/payload-service/internal/objectstore"

// Client is the MinIO-backed implementation of Store.
type Client struct {
	api     *minio.Client
	presign *minio.Client

	bucket     string
	presignTTL time.Duration
	partSize   uint64

	metrics *observability.Metrics
	tracer  trace.Tracer
}

// Client implements the Store contract.
var _ Store = (*Client)(nil)

// New builds a storage client from the configuration. When a public endpoint
// is configured, a second client is created for signing download URLs: the
// signature covers the host, so a URL meant for the outside world has to be
// signed against the name the outside world uses.
//
// Telemetry is optional: a nil metrics value records nothing, which is what a
// test that only cares about storage behaviour passes.
//
// No request is made here — connectivity is reported by Ping and by
// EnsureBucket at startup.
func New(_ context.Context, cfg config.S3Config, metrics *observability.Metrics) (*Client, error) {
	if cfg.PartSize <= 0 {
		return nil, fmt.Errorf("objectstore: part size %d must be greater than zero", cfg.PartSize)
	}

	api, err := newMinioClient(cfg, cfg.Endpoint)
	if err != nil {
		return nil, err
	}

	presign := api
	if endpoint := cfg.PresignEndpoint(); endpoint != cfg.Endpoint {
		presign, err = newMinioClient(cfg, endpoint)
		if err != nil {
			return nil, err
		}
	}

	return &Client{
		api:        api,
		presign:    presign,
		bucket:     cfg.Bucket,
		presignTTL: cfg.PresignTTL,
		partSize:   uint64(cfg.PartSize),
		metrics:    metrics,
		tracer:     otel.Tracer(tracerName),
	}, nil
}

func newMinioClient(cfg config.S3Config, endpoint string) (*minio.Client, error) {
	transport, err := minio.DefaultTransport(cfg.UseSSL)
	if err != nil {
		return nil, fmt.Errorf("objectstore: build transport for %s: %w", endpoint, err)
	}

	client, err := minio.New(endpoint, &minio.Options{
		Creds: credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		// Without an explicit region the client resolves the bucket's own
		// before signing, which turns Presign into a network call against
		// the endpoint it signs for — one the public endpoint need not
		// answer from inside the cluster.
		Region: cfg.Region,
		Secure: cfg.UseSSL,
		// The storage's own transport, wrapped so each S3 request becomes a
		// client span under the operation that made it (SYSTEM_DESIGN.md 9.2).
		// Wrapping minio's transport rather than replacing it keeps its
		// connection pool and timeouts as the client sized them.
		Transport: otelhttp.NewTransport(transport),
	})
	if err != nil {
		return nil, fmt.Errorf("objectstore: connect to %s: %w", endpoint, err)
	}
	return client, nil
}

// observe wraps one storage operation in a span and records its latency.
// Presign makes no request at all, so without this the only sign of it in a
// trace would be its absence.
func (c *Client) observe(ctx context.Context, op, key string, fn func(context.Context) error) error {
	ctx, span := c.tracer.Start(ctx, "objectstore."+op,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("objectstore.operation", op),
			attribute.String("objectstore.bucket", c.bucket),
			attribute.String("objectstore.key", key),
		))
	defer span.End()

	started := time.Now()
	err := fn(ctx)
	c.metrics.ObjectStoreOp(ctx, op, time.Since(started))

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// EnsureBucket creates the bucket unless it is already there. Two replicas
// starting at once may both decide to create it; the loser's error is the
// expected outcome of that race, not a failure.
func (c *Client) EnsureBucket(ctx context.Context) error {
	exists, err := c.api.BucketExists(ctx, c.bucket)
	if err != nil {
		return fmt.Errorf("objectstore: check bucket %s: %w", c.bucket, err)
	}
	if exists {
		return nil
	}

	if err := c.api.MakeBucket(ctx, c.bucket, minio.MakeBucketOptions{}); err != nil {
		switch minio.ToErrorResponse(err).Code {
		case "BucketAlreadyOwnedByYou", "BucketAlreadyExists":
			return nil
		default:
			return fmt.Errorf("objectstore: create bucket %s: %w", c.bucket, err)
		}
	}
	return nil
}

// Put streams r into the bucket, hashing the bytes as they pass through, so
// the payload is never held in memory in full and never read twice. With
// size = -1 the upload is chunked into parts of the configured size and a
// single thread, which caps the buffered part at exactly that size.
func (c *Client) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) (PutResult, error) {
	hash := sha256.New()

	var info minio.UploadInfo
	err := c.observe(ctx, "put", key, func(ctx context.Context) error {
		var putErr error
		info, putErr = c.api.PutObject(ctx, c.bucket, key, io.TeeReader(r, hash), size, minio.PutObjectOptions{
			ContentType:           contentType,
			PartSize:              c.partSize,
			NumThreads:            1,
			ConcurrentStreamParts: false,
		})
		if putErr != nil {
			return translateError("put", key, putErr)
		}
		return nil
	})
	if err != nil {
		return PutResult{}, err
	}

	return PutResult{
		Key:            info.Key,
		ETag:           info.ETag,
		ContentType:    contentType,
		ChecksumSHA256: hex.EncodeToString(hash.Sum(nil)),
		SizeBytes:      info.Size,
	}, nil
}

// Presign returns a download URL valid for the configured TTL. Log it only
// through RedactPresigned — the raw URL grants access to the object.
func (c *Client) Presign(ctx context.Context, key string) (string, error) {
	var signed string
	err := c.observe(ctx, "presign", key, func(ctx context.Context) error {
		u, presignErr := c.presign.PresignedGetObject(ctx, c.bucket, key, c.presignTTL, nil)
		if presignErr != nil {
			return translateError("presign", key, presignErr)
		}
		signed = u.String()
		return nil
	})
	if err != nil {
		return "", err
	}
	return signed, nil
}

// Stat reports the object's metadata.
func (c *Client) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	var info minio.ObjectInfo
	err := c.observe(ctx, "stat", key, func(ctx context.Context) error {
		var statErr error
		info, statErr = c.api.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
		if statErr != nil {
			return translateError("stat", key, statErr)
		}
		return nil
	})
	if err != nil {
		return ObjectInfo{}, err
	}

	return ObjectInfo{
		Key:          info.Key,
		ETag:         info.ETag,
		ContentType:  info.ContentType,
		SizeBytes:    info.Size,
		LastModified: info.LastModified,
	}, nil
}

// Delete removes the object. It backs the compensating action of the create
// flow — upload succeeded, insert failed — so a missing object counts as
// success and repeating the call is safe.
func (c *Client) Delete(ctx context.Context, key string) error {
	return c.observe(ctx, "delete", key, func(ctx context.Context) error {
		if err := c.api.RemoveObject(ctx, c.bucket, key, minio.RemoveObjectOptions{}); err != nil {
			if translated := translateError("delete", key, err); errors.Is(translated, domain.ErrNotFound) {
				return nil
			}
			return fmt.Errorf("objectstore: delete %s: %w", key, err)
		}
		return nil
	})
}

// Ping reports whether the storage answers and the bucket is reachable,
// backing the /readyz probe.
func (c *Client) Ping(ctx context.Context) error {
	if _, err := c.api.BucketExists(ctx, c.bucket); err != nil {
		return fmt.Errorf("objectstore: ping: %w", err)
	}
	return nil
}

// translateError maps the storage's own error codes onto the domain
// vocabulary. Only "the object or bucket is gone" is meaningful to the layers
// above; everything else stays an opaque infrastructure failure, and whether
// it is worth retrying is decided by the worker.
func translateError(op, key string, err error) error {
	switch minio.ToErrorResponse(err).Code {
	case "NoSuchKey", "NoSuchBucket":
		return fmt.Errorf("objectstore: %s %s: %w", op, key, domain.ErrNotFound)
	default:
		return fmt.Errorf("objectstore: %s %s: %w", op, key, err)
	}
}
