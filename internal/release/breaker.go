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

func minSemanticSamples(opts Options) int {
	if opts.SemanticMinSamples <= 0 {
		return Defaults().SemanticMinSamples
	}
	return opts.SemanticMinSamples
}

func semanticFloor(opts Options) float64 {
	if opts.SemanticScoreFloor <= 0 {
		return Defaults().SemanticScoreFloor
	}
	return opts.SemanticScoreFloor
}

func semanticTolerance(opts Options) float64 {
	if opts.SemanticScoreTolerance <= 0 {
		return Defaults().SemanticScoreTolerance
	}
	return opts.SemanticScoreTolerance
}

func semanticRegression(obs Observation, opts Options) bool {
	ctrl, cand := obs.Control, obs.Candidate
	minSamples := float64(minSemanticSamples(opts))
	if cand.SemanticSamples < minSamples {
		return false
	}
	avg := cand.SemanticAvg()
	return avg < semanticFloor(opts) || (ctrl.SemanticSamples >= minSamples && avg < ctrl.SemanticAvg()-semanticTolerance(opts))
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
	return cand.P99 > ctrl.P99*(1+opts.LatencyTolerance)
}

// isStageHealthy verifies full post-convergence stage metrics before promoting to the next tier.
func isStageHealthy(obs Observation, opts Options) bool {
	ctrl, cand := obs.Control, obs.Candidate
	if ctrl.Completed <= 0 || cand.Completed <= 0 {
		return false
	}
	errOK := rate(cand.Errors, cand.Completed) <= rate(ctrl.Errors, ctrl.Completed)+opts.ErrorTolerance
	p99OK := cand.P99 <= ctrl.P99*(1+opts.LatencyTolerance)
	return errOK && p99OK && !semanticRegression(obs, opts)
}
