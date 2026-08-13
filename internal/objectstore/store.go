// Package objectstore keeps payload files out of the database: it streams
// uploads into an S3-compatible bucket, hands out short-lived presigned URLs
// for the worker and the client, and removes objects again when the job they
// belong to could not be persisted.
//
// Nothing in this package buffers a payload in memory — every operation works
// on an io.Reader — and no caller may choose an object key: keys are derived
// server-side by NewObjectKey so that a client-supplied filename can never
// reach the storage path.
package objectstore

import (
	"context"
	"io"
	"time"
)

// Store is the object storage contract used by the API service (upload and
// its compensating delete) and by the worker (presign and stat).
type Store interface {
	// EnsureBucket creates the configured bucket unless it already exists.
	// It is idempotent and safe to call from every starting replica.
	EnsureBucket(ctx context.Context) error

	// Put streams r into the bucket under key. Pass the payload length as
	// size, or -1 when it is unknown — then the upload is split into parts
	// of the configured size, which bounds the memory it holds.
	Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) (PutResult, error)

	// Presign returns a time-limited download URL for key. The lifetime
	// comes from the configuration; the URL points at the public endpoint
	// when one is configured.
	Presign(ctx context.Context, key string) (string, error)

	// Stat reports the stored object's metadata. It returns an error
	// matching domain.ErrNotFound when the object is absent.
	Stat(ctx context.Context, key string) (ObjectInfo, error)

	// Delete removes the object. Deleting a key that does not exist is not
	// an error, so the compensating path stays safe to repeat.
	Delete(ctx context.Context, key string) error
}

// PutResult describes an object as it was stored. ChecksumSHA256 is computed
// while the payload streams through, so it costs no extra pass over the data
// and no extra memory.
type PutResult struct {
	Key            string
	ETag           string
	ContentType    string
	ChecksumSHA256 string
	SizeBytes      int64
}

// ObjectInfo is the subset of stored metadata the service cares about.
type ObjectInfo struct {
	Key          string
	ETag         string
	ContentType  string
	SizeBytes    int64
	LastModified time.Time
}
