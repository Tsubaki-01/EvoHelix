package protocol

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
)

const (
	DefaultBootstrapResamples   = 2000
	DefaultStatAlpha            = .05
	DefaultMinStatCases         = 20
	DefaultNonInferiorityMargin = .02
	MinP99BootstrapCases        = 100
)

type StatConfig struct {
	Alpha                                 float64
	MinCases                              int
	NonInferiorityMargin                  float64
	LatencyTolerance                      float64
	TrialsPerCase, BaseTrials, CandTrials int
}

type MetricCheckStat struct {
	Method   string  `json:"method"`
	Metric   string  `json:"metric"`
	Gain     float64 `json:"gain"`
	PValue   float64 `json:"p_value"`
	CILow    float64 `json:"ci_low"`
	CIHigh   float64 `json:"ci_high"`
	Passed   bool    `json:"passed"`
	LowPower bool    `json:"low_power,omitempty"`
}

type StatSignificance struct {
	Method          string                     `json:"method"`
	Metric          string                     `json:"metric"`
	Alpha           float64                    `json:"alpha"`
	Gain            float64                    `json:"gain"`
	PValue          float64                    `json:"p_value"`
	CILow           float64                    `json:"ci_low"`
	CIHigh          float64                    `json:"ci_high"`
	Significant     bool                       `json:"significant"`
	LowPower        bool                       `json:"low_power,omitempty"`
	SecondaryChecks map[string]MetricCheckStat `json:"secondary_checks,omitempty"`
}

func ExactMcNemarPValue(wins, losses int) float64 {
	n := wins + losses
	if n <= 0 {
		return 1
	}
	logN, _ := math.Lgamma(float64(n + 1))
	var p float64
	for k := wins; k <= n; k++ {
		a, _ := math.Lgamma(float64(k + 1))
		b, _ := math.Lgamma(float64(n - k + 1))
		p += math.Exp(logN - a - b - float64(n)*math.Ln2)
	}
	return min(1, max(0, p))
}

type cluster struct {
	passed, trials, passAtK, passPowK int64
	calls, errors, tokens, costMicros int64
	latencies                         []int64
}

func clusters(rows []EvalResult, ids []string, k int) []cluster {
	index := make(map[string]int, len(ids))
	for i, id := range ids {
		index[id] = i
	}
	out := make([]cluster, len(ids))
	for _, r := range rows {
		i, ok := index[r.CaseID]
		if !ok {
			continue
		}
		c := &out[i]
		c.trials++
		if r.Passed {
			c.passed++
			c.passAtK = 1
		}
		c.calls += r.ToolCallCount
		c.errors += r.ToolErrorCount
		c.tokens += r.TokenUsage
		c.costMicros += r.CostMicros
		c.latencies = append(c.latencies, r.LatencyMS)
	}
	for i, c := range out {
		if c.passed == int64(max(1, k)) {
			out[i].passPowK = 1
		}
	}
	return out
}

func (c *cluster) sum(rows []cluster, sample []int, latency bool) {
	*c = cluster{latencies: c.latencies[:0]}
	for _, i := range sample {
		c.add(&rows[i], latency)
	}
}
func (c *cluster) add(r *cluster, latency bool) {
	c.passed += r.passed
	c.trials += r.trials
	c.passAtK += r.passAtK
	c.passPowK += r.passPowK
	c.calls += r.calls
	c.errors += r.errors
	c.tokens += r.tokens
	c.costMicros += r.costMicros
	if latency {
		c.latencies = append(c.latencies, r.latencies...)
	}
}

func fraction(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func (c *cluster) value(metric string, n int) float64 {
	switch metric {
	case "pass_rate":
		return fraction(c.passed, c.trials)
	case "pass_at_k":
		return fraction(c.passAtK, int64(n))
	case "pass_pow_k":
		return fraction(c.passPowK, int64(n))
	case "tool_error_rate":
		return fraction(c.errors, c.calls)
	case "avg_agent_tokens":
		return fraction(c.tokens, c.trials)
	case "cost_micros":
		return float64(c.costMicros)
	case "p99_latency_ms":
		slices.Sort(c.latencies)
		m := len(c.latencies)
		if m > 0 {
			return float64(c.latencies[m-1-m/100])
		}
	}
	return 0
}

func metricGain(metric string, a, b float64) float64 {
	switch metric {
	case "tool_error_rate":
		return a - b
	case "cost_micros", "avg_agent_tokens", "p99_latency_ms":
		if a == 0 {
			return 0
		}
		return (a - b) / a
	default:
		return b - a
	}
}

func sortedCases(ids []string) []string {
	ids = slices.Clone(ids)
	slices.Sort(ids)
	return ids
}

func pairedRNG(ids []string) *rand.Rand {
	seed := sha256.Sum256([]byte(strings.Join(ids, "\x00")))
	return rand.New(rand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:16])))
}

// The first sample is the observed dataset. Each subsequent sample uses
// the same case indices for both runs and all metrics.
func bootstrap(ids []string, visit func([]int, bool)) {
	rng := pairedRNG(ids)
	sample := make([]int, len(ids))
	for i := range sample {
		sample[i] = i
	}
	visit(sample, true)
	for range DefaultBootstrapResamples {
		for i := range sample {
			sample[i] = rng.IntN(len(ids))
		}
		visit(sample, false)
	}
}

func interval(values []float64, alpha float64) (float64, float64) {
	slices.Sort(values)
	quantile := func(p float64) float64 {
		x := p * float64(len(values)-1)
		i := int(x)
		return values[i] + (x-float64(i))*(values[min(i+1, len(values)-1)]-values[i])
	}
	return quantile(alpha / 2), quantile(1 - alpha/2)
}

type PairedSample struct {
	Wins, Losses, Ties int
	ids                []string
	base, cand         []cluster
	cfg                StatConfig
}

func PairRuns(baseline, candidate []EvalResult, expectedIDs []string, cfg StatConfig) PairedSample {
	ids := sortedCases(expectedIDs)

	base := clusters(baseline, ids, max(cfg.BaseTrials, cfg.TrialsPerCase))
	cand := clusters(candidate, ids, max(cfg.CandTrials, cfg.TrialsPerCase))
	result := PairedSample{ids: ids, base: base, cand: cand, cfg: cfg}
	for i, a := range base {
		b := cand[i]
		switch diff := b.passed*a.trials - a.passed*b.trials; {
		case diff > 0:
			result.Wins++
		case diff < 0:
			result.Losses++
		default:
			result.Ties++
		}
	}
	return result
}

func (pairs PairedSample) permutationPValue(metric string, observed float64) (float64, int) {
	differs := make([]bool, len(pairs.ids))
	discordant := 0
	for i := range pairs.ids {
		differs[i] = pairs.base[i].value(metric, 1) != pairs.cand[i].value(metric, 1)
		if differs[i] {
			discordant++
		}
	}
	if observed <= 0 {
		return 1, discordant
	}
	rng := pairedRNG(pairs.ids)
	n := len(pairs.ids)
	latency := metric == "p99_latency_ms"
	var a, b cluster
	count := 0
	// Balance complete sign patterns when they divide the resampling budget.
	balanced := discordant <= bits.TrailingZeros(DefaultBootstrapResamples)
	offset := rng.Int()
	for draw := range DefaultBootstrapResamples {
		signs := draw ^ offset
		a = cluster{latencies: a.latencies[:0]}
		b = cluster{latencies: b.latencies[:0]}
		for i := range pairs.ids {
			x, y := &pairs.base[i], &pairs.cand[i]
			flip := rng.IntN(2)
			if balanced && differs[i] {
				flip = signs & 1
				signs >>= 1
			}
			if flip == 1 {
				x, y = y, x
			}
			a.add(x, latency)
			b.add(y, latency)
		}
		if metricGain(metric, a.value(metric, n), b.value(metric, n)) >= observed {
			count++
		}
	}
	return float64(count+1) / float64(DefaultBootstrapResamples+1), discordant
}

func (pairs PairedSample) Significance(primary string, secondary ...string) *StatSignificance {
	cfg := pairs.cfg
	n := len(pairs.ids)
	if cfg.Alpha <= 0 {
		cfg.Alpha = DefaultStatAlpha
	}
	if cfg.MinCases <= 0 {
		cfg.MinCases = DefaultMinStatCases
	}
	if cfg.NonInferiorityMargin <= 0 {
		cfg.NonInferiorityMargin = DefaultNonInferiorityMargin
	}
	if cfg.LatencyTolerance <= 0 {
		cfg.LatencyTolerance = .10
	}
	metrics := append([]string{primary}, secondary...)
	checks := make([]MetricCheckStat, len(metrics))
	gains := make([][]float64, len(metrics))
	for i, m := range metrics {
		checks[i] = MetricCheckStat{Metric: m, Method: "paired_cluster_bootstrap", LowPower: n < cfg.MinCases}
		if m == "p99_latency_ms" && n < MinP99BootstrapCases {
			checks[i].Method = "ratio_bound"
			checks[i].LowPower = true
			checks[i].PValue = 1
		} else {
			gains[i] = make([]float64, 0, DefaultBootstrapResamples)
		}
	}
	latency := slices.Contains(metrics, "p99_latency_ms")
	var a, b cluster
	bootstrap(pairs.ids, func(sample []int, observed bool) {
		collect := latency && (observed || n >= MinP99BootstrapCases)
		a.sum(pairs.base, sample, collect)
		b.sum(pairs.cand, sample, collect)
		for i, m := range metrics {
			if !observed && gains[i] == nil {
				continue
			}
			av, bv := a.value(m, n), b.value(m, n)
			gain := metricGain(m, av, bv)
			if observed {
				checks[i].Gain = gain
				if gains[i] == nil {
					checks[i].Passed = bv <= av*(1+cfg.LatencyTolerance)
				}
			} else {
				gains[i] = append(gains[i], gain)
			}
		}
	})
	for i, values := range gains {
		if values == nil {
			continue
		}
		c := &checks[i]
		c.CILow, c.CIHigh = interval(values, cfg.Alpha)
		margin := cfg.NonInferiorityMargin
		switch c.Metric {
		case "cost_micros", "avg_agent_tokens":
			margin = .10
		case "p99_latency_ms":
			margin = cfg.LatencyTolerance
		}
		c.Passed = c.CILow >= -margin
	}
	p := checks[0]
	if primary == "pass_rate" && max(cfg.TrialsPerCase, cfg.BaseTrials, cfg.CandTrials) <= 1 {
		p.Method = "exact_mcnemar"
		p.PValue = ExactMcNemarPValue(pairs.Wins, pairs.Losses)
		p.LowPower = p.LowPower || math.Pow(.5, float64(pairs.Wins+pairs.Losses)) >= cfg.Alpha
	} else if gains[0] != nil {
		var discordant int
		p.PValue, discordant = pairs.permutationPValue(primary, p.Gain)
		p.LowPower = p.LowPower || math.Pow(.5, float64(discordant)) >= cfg.Alpha
	}
	s := &StatSignificance{
		Method: p.Method, Metric: primary, Alpha: cfg.Alpha, Gain: p.Gain,
		PValue: p.PValue, CILow: p.CILow, CIHigh: p.CIHigh, LowPower: p.LowPower,
		Significant: !p.LowPower && p.Gain > 0 && p.PValue < cfg.Alpha,
	}
	if len(secondary) > 0 {
		s.SecondaryChecks = make(map[string]MetricCheckStat, len(secondary))
		for _, c := range checks[1:] {
			s.SecondaryChecks[c.Metric] = c
		}
	}
	return s
}

func SealedGeneralizationCI(visiblePassRate float64, candVisible []EvalResult, expectedVisibleIDs []string, candSealed []EvalResult, expectedSealedIDs []string, trialsPerCase int, alpha float64) (float64, float64) {
	if alpha <= 0 {
		alpha = DefaultStatAlpha
	}
	visible := clusters(candVisible, sortedCases(expectedVisibleIDs), trialsPerCase)
	ids := sortedCases(expectedSealedIDs)
	sealed := clusters(candSealed, ids, trialsPerCase)
	rng := pairedRNG(ids)
	sampleRate := func(rows []cluster) float64 {
		var passed, trials int64
		for range rows {
			c := &rows[rng.IntN(len(rows))]
			passed += c.passed
			trials += c.trials
		}
		return fraction(passed, trials)
	}
	gaps := make([]float64, DefaultBootstrapResamples)
	for i := range gaps {
		if len(candVisible) > 0 && len(visible) > 0 {
			visiblePassRate = sampleRate(visible)
		}
		gaps[i] = visiblePassRate - sampleRate(sealed)
	}
	return interval(gaps, alpha)
}
