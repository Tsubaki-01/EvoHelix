package release

import (
	"context"
	"time"
)

const (
	fastWindowSeconds  = 3
	fastMinSamplesPerS = 50
	slowErrorFloor     = 0.05 // 5% candidate error rate floor for slow-window tripping.
	slowWindowDuration = 30 * time.Second
)

// shouldTripFast checks whether all participating gateways reported 3 consecutive
// complete 1-second buckets with >= 50 samples and > 20% error rate.
func (c Controller) shouldTripFast(ctx context.Context, rel Release, participants []string, now time.Time) (bool, error) {
	return c.store().hasConsecutiveFatalBuckets(ctx, rel.ID, rel.Ratio, now.Unix()-fastWindowSeconds, participants)
}

func semanticRegression(obs Observation, opts Options) bool {
	ctrl, cand := obs.Control, obs.Candidate
	if cand.SemanticVetos > 0 {
		return true
	}
	opts = opts.withDefaults()
	minSamples := float64(opts.SemanticMinSamples)
	if cand.SemanticSamples < minSamples {
		return false
	}
	avg := cand.SemanticAvg()
	if avg < opts.SemanticScoreFloor || (ctrl.SemanticSamples >= minSamples && avg < ctrl.SemanticAvg()-opts.SemanticScoreTolerance) {
		return true
	}
	candFail := rate(cand.SemanticFailures, cand.SemanticSamples)
	if ctrl.SemanticSamples < minSamples {
		return candFail >= .20
	}
	return candFail >= slowErrorFloor && candFail > rate(ctrl.SemanticFailures, ctrl.SemanticSamples)+opts.ErrorTolerance
}

// isSlowRegression checks error rates, latency and semantic quality over the slow window.
func isSlowRegression(obs Observation, opts Options) bool {
	if semanticRegression(obs, opts) {
		return true
	}
	ctrl, cand := obs.Control, obs.Candidate
	if ctrl.Completed <= 0 || cand.Completed <= 0 {
		return false
	}
	exceedsRate := func(ctrlRate, candRate float64) bool {
		return candRate >= slowErrorFloor && candRate > ctrlRate+opts.ErrorTolerance
	}
	if exceedsRate(rate(ctrl.Errors, ctrl.Completed), rate(cand.Errors, cand.Completed)) {
		return true
	}
	if ctrl.Calls > 0 && cand.Calls > 0 && exceedsRate(rate(ctrl.ToolErrors, ctrl.Calls), rate(cand.ToolErrors, cand.Calls)) {
		return true
	}
	return ctrl.P99 > 0 && cand.P99 > 0 && cand.P99 > ctrl.P99*(1+opts.LatencyTolerance)
}

// isStageHealthy verifies full post-convergence stage metrics before promoting to the next tier.
func isStageHealthy(obs Observation, opts Options) bool {
	ctrl, cand := obs.Control, obs.Candidate
	if ctrl.Completed <= 0 || cand.Completed <= 0 {
		return false
	}
	errOK := rate(cand.Errors, cand.Completed) <= rate(ctrl.Errors, ctrl.Completed)+opts.ErrorTolerance
	p99OK := (ctrl.P99 == 0 && cand.P99 == 0) || (ctrl.P99 > 0 && cand.P99 > 0 && cand.P99 <= ctrl.P99*(1+opts.LatencyTolerance))
	toolsOK := ctrl.Calls == 0 || cand.Calls == 0 || rate(cand.ToolErrors, cand.Calls) <= rate(ctrl.ToolErrors, ctrl.Calls)+opts.ErrorTolerance
	return errOK && p99OK && toolsOK && !semanticRegression(obs, opts)
}
