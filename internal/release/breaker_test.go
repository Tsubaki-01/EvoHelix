package release

import "testing"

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
	control := Cohort{Completed: 100, P99: 100}
	for _, tc := range []struct {
		name      string
		candidate Cohort
		healthy   bool
	}{
		{"at tolerances", Cohort{Completed: 100, Errors: 1, P99: 110}, true},
		{"below breaker floor but outside promotion tolerance", Cohort{Completed: 100, Errors: 2, P99: 100}, false},
		{"p99 regression", Cohort{Completed: 100, P99: 111}, false},
		{"no candidate traffic", Cohort{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isStageHealthy(Observation{Control: control, Candidate: tc.candidate}, Defaults()); got != tc.healthy {
				t.Fatalf("healthy = %t", got)
			}
		})
	}
}
