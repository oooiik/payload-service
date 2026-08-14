//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"log"
	"os"
	"testing"
	"time"
)

// Package e2e covers the ten mandatory scenarios of SYSTEM_DESIGN.md 12
// against a real stack: the API, the worker, PostgreSQL, MinIO, NATS
// JetStream, the WireMock processor and — for the tracing scenario — an OTel
// collector and Jaeger.
//
// Run it with `make test-e2e`. Two environment variables help while
// developing a scenario:
//
//	E2E_SKIP_UP=1     use the contour that is already running, do not rebuild
//	E2E_KEEP_STACK=1  leave the containers up after the run, for inspection

// testStack is the contour every test in the package talks to.
var testStack *stack

func TestMain(m *testing.M) {
	code, err := run(m)
	if err != nil {
		log.Printf("e2e: %v", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// run owns the stack lifecycle. It is separate from TestMain so the teardown
// runs on every exit path — os.Exit skips deferred functions.
func run(m *testing.M) (int, error) {
	s, err := newStack()
	if err != nil {
		return 0, err
	}
	testStack = s

	ctx, cancel := context.WithTimeout(context.Background(), stackUpTimeout)
	defer cancel()

	if os.Getenv("E2E_SKIP_UP") == "1" {
		log.Printf("e2e: E2E_SKIP_UP=1, using the running contour at %s", s.apiURL)
		if err := s.waitReady(ctx); err != nil {
			return 0, err
		}
	} else {
		started := time.Now()
		log.Printf("e2e: bringing the contour up (project %s)", projectName)
		if err := s.up(ctx); err != nil {
			return 0, fmt.Errorf("bring the contour up: %w", err)
		}
		log.Printf("e2e: contour ready in %s", time.Since(started).Round(time.Second))
	}

	code := m.Run()

	if os.Getenv("E2E_KEEP_STACK") == "1" {
		log.Printf("e2e: E2E_KEEP_STACK=1, leaving the contour running")
		return code, nil
	}

	downCtx, downCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer downCancel()
	if err := s.down(downCtx); err != nil {
		log.Printf("e2e: tearing the contour down: %v", err)
	}
	return code, nil
}
