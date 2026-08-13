//go:build integration

package testsupport

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/minio"
)

// MinIO container settings. Integration tests talk to a real S3-compatible
// server (SYSTEM_DESIGN.md section 2) — the streaming behaviour of the
// uploads is exactly what a mock would fail to reproduce.
const (
	// The tag is the one the testcontainers module itself is tested against.
	minioImage    = "minio/minio:RELEASE.2024-01-16T16-07-38Z"
	minioUser     = "testminio"
	minioPassword = "testminio"
)

// MinIO describes a running throwaway object storage.
type MinIO struct {
	// Endpoint is the host:port form the S3 client expects — no scheme.
	Endpoint  string
	AccessKey string
	SecretKey string
}

// StartMinIO boots a throwaway MinIO and returns its connection details along
// with a stop function the caller must invoke. Like StartPostgres it is meant
// for TestMain, which owns one container per package.
func StartMinIO(ctx context.Context) (cfg MinIO, stop func(), err error) {
	container, err := minio.Run(ctx, minioImage,
		minio.WithUsername(minioUser),
		minio.WithPassword(minioPassword),
	)
	if err != nil {
		return MinIO{}, nil, fmt.Errorf("testsupport: start minio: %w", err)
	}

	stop = func() { _ = testcontainers.TerminateContainer(container) }

	endpoint, err := container.ConnectionString(ctx)
	if err != nil {
		stop()
		return MinIO{}, nil, fmt.Errorf("testsupport: minio endpoint: %w", err)
	}

	return MinIO{
		Endpoint:  endpoint,
		AccessKey: minioUser,
		SecretKey: minioPassword,
	}, stop, nil
}
