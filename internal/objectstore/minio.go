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

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

// Client is the MinIO-backed implementation of Store.
type Client struct {
	api     *minio.Client
	presign *minio.Client

	bucket     string
	presignTTL time.Duration
	partSize   uint64
}

// Client implements the Store contract.
var _ Store = (*Client)(nil)

// New builds a storage client from the configuration. When a public endpoint
// is configured, a second client is created for signing download URLs: the
// signature covers the host, so a URL meant for the outside world has to be
// signed against the name the outside world uses.
//
// No request is made here — connectivity is reported by Ping and by
// EnsureBucket at startup.
func New(_ context.Context, cfg config.S3Config) (*Client, error) {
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
	}, nil
}

func newMinioClient(cfg config.S3Config, endpoint string) (*minio.Client, error) {
	client, err := minio.New(endpoint, &minio.Options{
		Creds: credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		// Without an explicit region the client resolves the bucket's own
		// before signing, which turns Presign into a network call against
		// the endpoint it signs for — one the public endpoint need not
		// answer from inside the cluster.
		Region: cfg.Region,
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("objectstore: connect to %s: %w", endpoint, err)
	}
	return client, nil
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

	info, err := c.api.PutObject(ctx, c.bucket, key, io.TeeReader(r, hash), size, minio.PutObjectOptions{
		ContentType:           contentType,
		PartSize:              c.partSize,
		NumThreads:            1,
		ConcurrentStreamParts: false,
	})
	if err != nil {
		return PutResult{}, translateError("put", key, err)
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
	u, err := c.presign.PresignedGetObject(ctx, c.bucket, key, c.presignTTL, nil)
	if err != nil {
		return "", translateError("presign", key, err)
	}
	return u.String(), nil
}

// Stat reports the object's metadata.
func (c *Client) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	info, err := c.api.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return ObjectInfo{}, translateError("stat", key, err)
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
	if err := c.api.RemoveObject(ctx, c.bucket, key, minio.RemoveObjectOptions{}); err != nil {
		if translated := translateError("delete", key, err); errors.Is(translated, domain.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("objectstore: delete %s: %w", key, err)
	}
	return nil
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
