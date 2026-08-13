// Package processortest provides a scripted stand-in for the processing
// service. The worker's unit tests drive its retry, dead-letter and terminate
// branches through it, so those tests need neither a container nor a network.
//
// It lives in its own package, the way httptest and iotest do, so that test
// scaffolding never links into the production binaries.
package processortest

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/oooiik/payload-service/internal/processor"
)

// Mock answers with whatever it was scripted to answer and records what it was
// asked. Every method is safe for concurrent use: the worker calls the
// processor from WORKER_CONCURRENCY goroutines, and a test asserting on the
// call count must not race with them.
type Mock struct {
	mu sync.Mutex

	// ProcessFunc, when set, decides the answer and takes precedence over
	// Result and Err. It receives the attempt number, starting at 1, which is
	// what lets a test fail the first two calls and succeed on the third.
	ProcessFunc func(ctx context.Context, req processor.ProcessRequest, call int) (processor.ProcessResult, error)

	// Result and Err are the fixed answer used when ProcessFunc is nil.
	Result processor.ProcessResult
	Err    error

	calls    int
	requests []processor.ProcessRequest
}

// NewSucceeding returns a mock that always answers 200 with the given JSON.
func NewSucceeding(result string) *Mock {
	return &Mock{Result: processor.ProcessResult{
		Result:     json.RawMessage(result),
		StatusCode: 200,
	}}
}

// NewFailing returns a mock that always fails with err.
func NewFailing(err error) *Mock {
	return &Mock{Err: err}
}

// Process records the request and returns the scripted answer.
func (m *Mock) Process(ctx context.Context, req processor.ProcessRequest) (processor.ProcessResult, error) {
	m.mu.Lock()
	m.calls++
	call := m.calls
	m.requests = append(m.requests, req)
	fn := m.ProcessFunc
	result, err := m.Result, m.Err
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req, call)
	}
	return result, err
}

// Calls reports how many times Process was called.
func (m *Mock) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// Requests returns a copy of every request the mock received, in order.
func (m *Mock) Requests() []processor.ProcessRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]processor.ProcessRequest(nil), m.requests...)
}

// LastRequest returns the most recent request and whether there was one.
func (m *Mock) LastRequest() (processor.ProcessRequest, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.requests) == 0 {
		return processor.ProcessRequest{}, false
	}
	return m.requests[len(m.requests)-1], true
}
