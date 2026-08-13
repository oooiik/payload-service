package processor

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/oooiik/payload-service/internal/config"
)

// The rates of SYSTEM_DESIGN.md 8.3 plus the reject scenario of docs/adr/0014,
// which together claim [0, 0.30) of the scale.
func designRates() config.ProcessorConfig {
	return config.ProcessorConfig{
		FailureRate: 0.10,
		TimeoutRate: 0.05,
		SlowRate:    0.10,
		RejectRate:  0.05,
	}
}

func TestScenarioPickerBands(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		draw float64
		want Scenario
	}{
		{name: "start of the scale is fail", draw: 0, want: ScenarioFail},
		{name: "inside the fail band", draw: 0.09, want: ScenarioFail},
		{name: "inside the timeout band", draw: 0.12, want: ScenarioTimeout},
		{name: "inside the slow band", draw: 0.20, want: ScenarioSlow},
		{name: "inside the reject band", draw: 0.27, want: ScenarioReject},
		{name: "past every band there is no scenario", draw: 0.31, want: ScenarioNone},
		{name: "end of the scale has no scenario", draw: 0.9999, want: ScenarioNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			picker := newScenarioPicker(designRates(), func() float64 { return tt.draw })
			assert.Equal(t, tt.want, picker.pick())
		})
	}
}

// A band owns its lower bound and not its upper one, so two adjacent bands can
// never both claim the same draw. Checked on rates binary floating point
// represents exactly — with the decimal rates of section 8.3 the bounds
// themselves land a rounding error away from where they read.
func TestScenarioPickerBandsAreHalfOpen(t *testing.T) {
	t.Parallel()

	cfg := config.ProcessorConfig{FailureRate: 0.25, TimeoutRate: 0.25, SlowRate: 0.25, RejectRate: 0.125}

	tests := []struct {
		draw float64
		want Scenario
	}{
		{draw: 0, want: ScenarioFail},
		{draw: 0.25, want: ScenarioTimeout},
		{draw: 0.5, want: ScenarioSlow},
		{draw: 0.75, want: ScenarioReject},
		{draw: 0.875, want: ScenarioNone},
	}

	for _, tt := range tests {
		picker := newScenarioPicker(cfg, func() float64 { return tt.draw })
		assert.Equal(t, tt.want, picker.pick(), "draw %v", tt.draw)
	}
}

// The property the e2e suite depends on: with every rate at zero the mock is
// never asked to misbehave, whatever the draw turns out to be.
func TestScenarioPickerIsSilentAtZeroRates(t *testing.T) {
	t.Parallel()

	picker := newScenarioPicker(config.ProcessorConfig{}, func() float64 { return 0 })
	assert.Empty(t, picker.bands)

	for range 100 {
		assert.Equal(t, ScenarioNone, picker.pick())
	}
}

// A zero-rate scenario must not take a slice of the scale, or the scenarios
// after it would be shifted by an empty band.
func TestScenarioPickerSkipsZeroRates(t *testing.T) {
	t.Parallel()

	cfg := config.ProcessorConfig{FailureRate: 0, TimeoutRate: 0, SlowRate: 0.20, RejectRate: 0}
	picker := newScenarioPicker(cfg, func() float64 { return 0 })

	assert.Len(t, picker.bands, 1)
	assert.Equal(t, ScenarioSlow, picker.pick())
}

// Each scenario has to occur as often as its rate says. Independent draws per
// scenario would make everything after the first one rarer than configured —
// which is exactly what the cumulative bands avoid.
func TestScenarioPickerHonoursConfiguredShares(t *testing.T) {
	t.Parallel()

	const draws = 10000

	var (
		i      int
		picker = newScenarioPicker(designRates(), func() float64 {
			v := float64(i) / draws
			i++
			return v
		})
		counts = map[Scenario]int{}
	)
	for range draws {
		counts[picker.pick()]++
	}

	// The tolerance covers the rounding error of the cumulative bounds, which
	// moves a band's edge by at most one draw out of ten thousand.
	const tolerance = 2

	assert.InDelta(t, 1000, counts[ScenarioFail], tolerance)
	assert.InDelta(t, 500, counts[ScenarioTimeout], tolerance)
	assert.InDelta(t, 1000, counts[ScenarioSlow], tolerance)
	assert.InDelta(t, 500, counts[ScenarioReject], tolerance)
	assert.InDelta(t, 7000, counts[ScenarioNone], tolerance)
}

// The production picker draws from the global source; all it has to prove here
// is that it stays inside the vocabulary the mock understands.
func TestScenarioPickerDefaultSource(t *testing.T) {
	t.Parallel()

	picker := newScenarioPicker(designRates(), nil)
	valid := map[Scenario]bool{
		ScenarioNone: true, ScenarioFail: true,
		ScenarioTimeout: true, ScenarioSlow: true, ScenarioReject: true,
	}

	for range 1000 {
		assert.True(t, valid[picker.pick()])
	}
}
