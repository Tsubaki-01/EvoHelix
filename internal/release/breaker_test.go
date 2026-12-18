package release

import "testing"

func TestSemanticRegression(t *testing.T) {
	defaults := Defaults()
	if defaults.SemanticMinSamples != 20 || defaults.SemanticScoreTolerance != .10 || defaults.SemanticScoreFloor != .70 {
		t.Fatalf("semantic defaults: %+v", defaults)
	}
	for _, tc := range []struct {
		name                                           string
		controlN, controlSum, candidateN, candidateSum float64
		opts                                           Options
		regression                                     bool
	}{
		{"silent failure", 0, 0, 25, 10, defaults, true},
		{"no samples", 25, 25, 0, 0, defaults, false},
		{"too few samples", 25, 25, 5, 2, defaults, false},
		{"below minimum", 25, 25, 19, 0, Options{}, false},
		{"at minimum", 0, 0, 20, 10, Options{}, true},
		{"at floor", 0, 0, 20, 14, defaults, false},
		{"relative drop", 20, 20, 20, 17, defaults, true},
		{"at tolerance", 20, 20, 20, 18, defaults, false},
		{"small control", 19, 19, 20, 17, defaults, false},
		{"custom floor", 0, 0, 5, 4, Options{SemanticMinSamples: 5, SemanticScoreFloor: .85}, true},
		{"custom tolerance", 25, 25, 25, 21, Options{SemanticScoreTolerance: .2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obs := Observation{
				Control:   Cohort{Completed: 100, P99: 100, SemanticSamples: tc.controlN, SemanticScoreSum: tc.controlSum},
				Candidate: Cohort{Completed: 100, P99: 100, SemanticSamples: tc.candidateN, SemanticScoreSum: tc.candidateSum},
			}
			if got := isSlowRegression(obs, tc.opts); got != tc.regression {
				t.Errorf("regression = %v", got)
			}
			if got := isStageHealthy(obs, tc.opts); got == tc.regression {
				t.Errorf("healthy = %v", got)
			}
		})
	}
}

func TestSlowRegression(t *testing.T) {
	opts := Defaults()
	for _, tc := range []struct {
		name               string
		control, candidate Cohort
		trip               bool
	}{
		{"below floor", Cohort{Completed: 100}, Cohort{Completed: 100, Errors: 4}, false},
		{"at floor", Cohort{Completed: 100}, Cohort{Completed: 100, Errors: 5}, true},
		{"at tolerance", Cohort{Completed: 100, Errors: 4}, Cohort{Completed: 100, Errors: 5}, false},
		{"above tolerance", Cohort{Completed: 100, Errors: 4}, Cohort{Completed: 100, Errors: 6}, true},
		{"tool regression", Cohort{Completed: 100, Calls: 100}, Cohort{Completed: 100, Calls: 100, ToolErrors: 6}, true},
		{"low tool errors", Cohort{Completed: 100, Calls: 100}, Cohort{Completed: 100, Calls: 100, ToolErrors: 4}, false},
		{"p99 at limit", Cohort{Completed: 100, P99: 100}, Cohort{Completed: 100, P99: 110}, false},
		{"p99 regression", Cohort{Completed: 100, P99: 100}, Cohort{Completed: 100, P99: 111}, true},
		{"missing control", Cohort{}, Cohort{Completed: 100, Errors: 50}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSlowRegression(Observation{Control: tc.control, Candidate: tc.candidate}, opts); got != tc.trip {
				t.Fatalf("trip = %t", got)
			}
		})
	}
}

func TestStageHealth(t *testing.T) {
	control := Cohort{Completed: 100, P99: 100, Calls: 100}
	for _, tc := range []struct {
		name      string
		candidate Cohort
		healthy   bool
	}{
		{"at tolerances", Cohort{Completed: 100, Errors: 1, P99: 110}, true},
		{"below breaker floor but outside promotion tolerance", Cohort{Completed: 100, Errors: 2, P99: 100}, false},
		{"p99 regression", Cohort{Completed: 100, P99: 111}, false},
		{"no candidate traffic", Cohort{}, false},
		{"tool regression", Cohort{Completed: 100, Calls: 100, ToolErrors: 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isStageHealthy(Observation{Control: control, Candidate: tc.candidate}, Defaults()); got != tc.healthy {
				t.Fatalf("healthy = %t", got)
			}
		})
	}
}

func TestSemanticFailuresAndVetos(t *testing.T) {
	for _, tc := range []struct {
		cand, ctrl Cohort
		want       bool
	}{
		{Cohort{SemanticVetos: 1}, Cohort{}, true},
		{Cohort{SemanticSamples: 20, SemanticScoreSum: 19, SemanticFailures: 4}, Cohort{}, true},
		{Cohort{SemanticSamples: 20, SemanticScoreSum: 19, SemanticFailures: 3}, Cohort{}, false},
		{Cohort{SemanticSamples: 20, SemanticScoreSum: 19, SemanticFailures: 3}, Cohort{SemanticSamples: 20, SemanticScoreSum: 19}, true},
	} {
		if semanticRegression(Observation{Candidate: tc.cand, Control: tc.ctrl}, Defaults()) != tc.want {
			t.Error(tc)
		}
	}
}

func TestMissingLatency(t *testing.T) {
	var obs Observation
	obs.Control.Completed, obs.Candidate.Completed = 100, 100
	obs.Candidate.P99 = 1
	if isSlowRegression(obs, Options{}) || isStageHealthy(obs, Options{}) {
		t.Error("missing control latency")
	}
	obs.Control.P99, obs.Candidate.P99 = 1, 0
	if isStageHealthy(obs, Options{}) {
		t.Error("missing candidate latency")
	}
}
