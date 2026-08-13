package processor

import (
	"math/rand/v2"

	"github.com/oooiik/payload-service/internal/config"
)

// ScenarioHeader is the request header the mock's high-priority stubs match
// on. A real processing service ignores it, which is what lets the same client
// code drive both.
const ScenarioHeader = "X-Mock-Scenario"

// Scenario is one failure mode the mock can be asked to play
// (SYSTEM_DESIGN.md 8.3). The empty value means "no header at all", which is
// the mock's normal, deterministic behaviour.
type Scenario string

// The scenarios the mock understands, in the order they claim the draw.
const (
	ScenarioNone    Scenario = ""
	ScenarioFail    Scenario = "fail"
	ScenarioTimeout Scenario = "timeout"
	ScenarioSlow    Scenario = "slow"
	ScenarioReject  Scenario = "reject"
)

// String returns the header value of the scenario.
func (s Scenario) String() string { return string(s) }

// scenarioBand is one scenario's slice of the [0,1) scale, addressed by its
// upper bound: a draw below it and above the previous band's bound selects it.
type scenarioBand struct {
	scenario Scenario
	upper    float64
}

// scenarioPicker turns the configured rates into at most one scenario per
// request.
//
// One draw decides, and the bands partition the scale in configuration order,
// so each scenario occurs exactly as often as its rate says — independent
// draws per scenario would silently shrink every rate after the first. What is
// left of the scale is the share of requests that carry no header at all; with
// every rate at zero that is all of them, which is what makes an e2e run
// reproducible.
type scenarioPicker struct {
	bands []scenarioBand

	// draw returns a value in [0,1). It is a field so a test can pin it;
	// production uses the global source, which is safe for concurrent use.
	draw func() float64
}

// newScenarioPicker builds the picker for the configured rates. Zero-rate
// scenarios are left out entirely rather than given an empty band.
func newScenarioPicker(cfg config.ProcessorConfig, draw func() float64) *scenarioPicker {
	if draw == nil {
		// G404 is not a finding here: this picks a fault-injection scenario
		// for a mock, and nothing about it is a secret or a token.
		draw = rand.Float64 //nolint:gosec
	}

	rates := []struct {
		scenario Scenario
		rate     float64
	}{
		{ScenarioFail, cfg.FailureRate},
		{ScenarioTimeout, cfg.TimeoutRate},
		{ScenarioSlow, cfg.SlowRate},
		{ScenarioReject, cfg.RejectRate},
	}

	var (
		bands      []scenarioBand
		cumulative float64
	)
	for _, r := range rates {
		if r.rate <= 0 {
			continue
		}
		cumulative += r.rate
		bands = append(bands, scenarioBand{scenario: r.scenario, upper: cumulative})
	}

	return &scenarioPicker{bands: bands, draw: draw}
}

// pick returns the scenario for one request, or ScenarioNone when the draw
// falls outside every band. Configuration validation guarantees the bands fit
// inside the scale (config.ProcessorConfig.ScenarioRatesSum).
func (p *scenarioPicker) pick() Scenario {
	if len(p.bands) == 0 {
		return ScenarioNone
	}

	v := p.draw()
	for _, band := range p.bands {
		if v < band.upper {
			return band.scenario
		}
	}
	return ScenarioNone
}
