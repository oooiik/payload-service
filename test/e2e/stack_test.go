//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The e2e stack is the dev contour plus the overlay in docker-compose.e2e.yml:
// deterministic mock, short backoff and just enough of the observability stack
// for the last scenario of SYSTEM_DESIGN.md 12 (docs/adr/0022).
//
// The tests own the stack: they bring it up, drive it and tear it down, so
// `make test-e2e` works on a clean machine with nothing running beforehand.
// Ports and the compose project name are deliberately not the ones `make up`
// uses — a developer's stack keeps running next to a test run.

const (
	// projectName keeps the e2e containers, networks and volumes apart from
	// the ones `make up` creates.
	projectName = "payload-service-e2e"

	// Host ports of the e2e contour. They differ from the .env defaults for
	// the same reason the project name does.
	apiPort      = "18080"
	workerPort   = "18081"
	postgresPort = "15432"
	minioPort    = "19000"
	minioUIPort  = "19001"
	natsPort     = "14222"
	natsMonPort  = "18222"
	wiremockPort = "18082"
	jaegerPort   = "16687"
	otelGRPCPort = "14317"
	otelHTTPPort = "14318"

	// stackUpTimeout covers a cold start: pulling images, building the dev
	// image and letting air compile both binaries inside the container.
	stackUpTimeout = 10 * time.Minute
	// readyTimeout is how long a service has to answer /readyz after its
	// container starts.
	readyTimeout = 4 * time.Minute
)

// stack drives the compose project the tests run against.
type stack struct {
	root string // repository root, the compose build context

	apiURL    string
	workerURL string
	jaegerURL string
	natsURL   string
}

// newStack locates the repository root and computes the endpoints of the e2e
// contour. It does not touch Docker yet.
func newStack() (*stack, error) {
	root, err := repoRoot()
	if err != nil {
		return nil, err
	}
	return &stack{
		root:      root,
		apiURL:    "http://localhost:" + apiPort,
		workerURL: "http://localhost:" + workerPort,
		jaegerURL: "http://localhost:" + jaegerPort,
		natsURL:   "nats://localhost:" + natsPort,
	}, nil
}

// repoRoot walks up from the test's working directory until it finds the
// compose file, so the tests can be run from anywhere.
func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("working directory: %w", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "docker-compose.yml")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("docker-compose.yml not found above the working directory")
		}
		dir = parent
	}
}

// composeEnv is the environment every compose invocation inherits: the host
// ports of this contour, plus whatever the caller overrides for one call.
//
// Values set here win over the repository .env, which compose reads on its
// own — that is what keeps the e2e contour off the developer's ports.
func (s *stack) composeEnv(extra map[string]string) []string {
	env := map[string]string{
		"COMPOSE_PROJECT_NAME":          projectName,
		"HOST_API_PORT":                 apiPort,
		"HOST_WORKER_PORT":              workerPort,
		"HOST_POSTGRES_PORT":            postgresPort,
		"HOST_MINIO_PORT":               minioPort,
		"HOST_MINIO_CONSOLE_PORT":       minioUIPort,
		"HOST_NATS_PORT":                natsPort,
		"HOST_NATS_MONITOR_PORT":        natsMonPort,
		"HOST_WIREMOCK_PORT":            wiremockPort,
		"HOST_JAEGER_PORT":              jaegerPort,
		"HOST_OTEL_COLLECTOR_GRPC_PORT": otelGRPCPort,
		"HOST_OTEL_COLLECTOR_HTTP_PORT": otelHTTPPort,
		"E2E_S3_PUBLIC_ENDPOINT":        "localhost:" + minioPort,
	}
	for k, v := range extra {
		env[k] = v
	}

	out := os.Environ()
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	return out
}

// compose runs one docker compose command against the e2e project and returns
// its combined output.
func (s *stack) compose(ctx context.Context, env map[string]string, args ...string) (string, error) {
	full := append([]string{
		"compose",
		"-f", "docker-compose.yml",
		"-f", "docker-compose.e2e.yml",
	}, args...)

	cmd := exec.CommandContext(ctx, "docker", full...)
	cmd.Dir = s.root
	cmd.Env = s.composeEnv(env)

	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	if err != nil {
		return buf.String(), fmt.Errorf("docker %s: %w\n%s", strings.Join(full, " "), err, buf.String())
	}
	return buf.String(), nil
}

// up brings the whole contour online and waits until both services report
// ready. A previous run that was interrupted is torn down first, so a leftover
// container never silently serves the new run.
func (s *stack) up(ctx context.Context) error {
	if _, err := s.compose(ctx, nil, "down", "-v", "--remove-orphans"); err != nil {
		return err
	}
	if _, err := s.compose(ctx, nil, "up", "-d", "--build", "--wait"); err != nil {
		return err
	}
	return s.waitReady(ctx)
}

// down removes the containers and their volumes.
func (s *stack) down(ctx context.Context) error {
	_, err := s.compose(ctx, nil, "down", "-v", "--remove-orphans")
	return err
}

// waitReady blocks until /readyz of both the API and the worker answers 200.
// The worker matters as much as the API: without it jobs never leave queued.
func (s *stack) waitReady(ctx context.Context) error {
	for _, target := range []struct{ name, url string }{
		{"api", s.apiURL},
		{"worker", s.workerURL},
	} {
		if err := waitHTTPOK(ctx, target.url+"/readyz", readyTimeout); err != nil {
			return fmt.Errorf("%s: %w", target.name, err)
		}
	}
	return nil
}

// recreateWorker restarts the worker with extra environment variables, which
// is how the failure scenarios of SYSTEM_DESIGN.md 12 switch the mock into a
// failing mode: the rates are worker configuration, not request data.
//
// Passing nil restores the contour's defaults.
func (s *stack) recreateWorker(ctx context.Context, env map[string]string) error {
	if _, err := s.compose(ctx, env, "up", "-d", "--no-deps", "--force-recreate", "worker"); err != nil {
		return err
	}
	return waitHTTPOK(ctx, s.workerURL+"/readyz", readyTimeout)
}

// killWorker takes the worker down the way a crashing pod goes: SIGKILL, no
// draining, messages left unacknowledged.
func (s *stack) killWorker(ctx context.Context) error {
	_, err := s.compose(ctx, nil, "kill", "-s", "KILL", "worker")
	return err
}

// startWorker brings the worker back after killWorker and waits for it to be
// ready again.
func (s *stack) startWorker(ctx context.Context) error {
	if _, err := s.compose(ctx, nil, "up", "-d", "--no-deps", "worker"); err != nil {
		return err
	}
	return waitHTTPOK(ctx, s.workerURL+"/readyz", readyTimeout)
}

// logs returns the tail of a service's logs, used to explain a failure.
func (s *stack) logs(ctx context.Context, service string, tail int) string {
	out, err := s.compose(ctx, nil, "logs", "--no-color", fmt.Sprintf("--tail=%d", tail), service)
	if err != nil {
		return out
	}
	return out
}

// waitHTTPOK polls a URL until it answers 200 or the timeout expires.
func waitHTTPOK(ctx context.Context, url string, timeout time.Duration) error {
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(timeout)

	var lastErr error
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
		} else {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("%s did not become ready in %s: %v", url, timeout, lastErr)
}

// fixture returns the path of a test fixture file.
func fixture(t *testing.T, name string) string {
	t.Helper()
	root, err := repoRoot()
	if err != nil {
		t.Fatalf("locate the repository root: %v", err)
	}
	return filepath.Join(root, "test", "fixtures", name)
}
