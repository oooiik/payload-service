//go:build integration

package testsupport

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"runtime"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// WireMock container settings. The mock is the one dependency whose behaviour
// lives entirely in JSON files, so it is also the one a Go double could not
// check: only a real server tells us whether deploy/wiremock/mappings parse,
// match and template the way section 8 describes.
const (
	wiremockImage = "wiremock/wiremock:3.13.1"
	wiremockPort  = "8080/tcp"

	// The container reads its stubs from this directory on startup. The path
	// is where the mappings must end up: testcontainers untars the source
	// directory into the parent of the path it is given, keeping the
	// directory's own name, so naming the target twice would misplace them.
	wiremockMappings = "/home/wiremock/mappings"
)

// StartWireMock boots a throwaway WireMock with the repository's own mappings
// mounted and returns its base URL along with a stop function the caller must
// invoke. Like the other helpers it is meant for TestMain, which owns one
// container per package.
func StartWireMock(ctx context.Context) (baseURL string, stop func(), err error) {
	mappings, err := wiremockMappingsDir()
	if err != nil {
		return "", nil, err
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        wiremockImage,
			ExposedPorts: []string{wiremockPort},
			Files: []testcontainers.ContainerFile{{
				HostFilePath:      mappings,
				ContainerFilePath: wiremockMappings,
				FileMode:          0o644,
			}},
			WaitingFor: wait.ForHTTP("/__admin/health").
				WithPort(wiremockPort).
				WithStatusCodeMatcher(func(status int) bool { return status == http.StatusOK }).
				WithStartupTimeout(2 * time.Minute),
		},
	})
	if err != nil {
		return "", nil, fmt.Errorf("testsupport: start wiremock: %w", err)
	}

	stop = func() { _ = testcontainers.TerminateContainer(container) }

	endpoint, err := container.PortEndpoint(ctx, wiremockPort, "http")
	if err != nil {
		stop()
		return "", nil, fmt.Errorf("testsupport: wiremock endpoint: %w", err)
	}
	return endpoint, stop, nil
}

// wiremockMappingsDir locates deploy/wiremock/mappings from this source file
// rather than from the working directory, which differs per test package.
func wiremockMappingsDir() (string, error) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("testsupport: cannot locate the repository root")
	}
	// <root>/internal/testsupport/wiremock.go
	root := filepath.Join(filepath.Dir(thisFile), "..", "..")
	return filepath.Join(root, "deploy", "wiremock", "mappings"), nil
}
