package agent

import "time"

// EstimatorConfig controls how remaining work is estimated.
type EstimatorConfig struct {
	// Alpha is the EWMA smoothing factor in (0, 1]. An EWMA with factor a
	// weighs recent samples like a simple moving average over roughly
	// N = 2/a - 1 samples. The default 0.1 gives N ≈ 19, about one long
	// trajectory's worth of calls: it follows a drifting backend without
	// jumping on every slow call.
	Alpha float64
	// ColdStartCallTime is used for a call type before its first call has
	// finished. During that window every call costs the same, so remaining
	// work is simply proportional to remaining call count (the "fall back to
	// call count" rule). Its value only matters for the first few calls.
	ColdStartCallTime time.Duration
}

// DefaultEstimatorConfig returns the documented defaults.
func DefaultEstimatorConfig() EstimatorConfig {
	return EstimatorConfig{Alpha: 0.1, ColdStartCallTime: 100 * time.Millisecond}
}

// Estimator keeps running averages learned from finished calls and
// trajectories, and turns them into a remaining-work estimate.
type Estimator struct {
	cfg EstimatorConfig

	llmMeanMs  float64
	toolMeanMs float64
	llmSeen    bool
	toolSeen   bool

	llmObserved  int
	toolObserved int

	lengthMean float64 // calls per completed trajectory
	lengthSeen bool
}

// NewEstimator builds an estimator, filling in defaults for zero fields.
func NewEstimator(cfg EstimatorConfig) *Estimator {
	def := DefaultEstimatorConfig()
	if cfg.Alpha <= 0 || cfg.Alpha > 1 {
		cfg.Alpha = def.Alpha
	}
	if cfg.ColdStartCallTime <= 0 {
		cfg.ColdStartCallTime = def.ColdStartCallTime
	}
	return &Estimator{cfg: cfg}
}

// ewma folds one sample into a running average.
func ewma(old float64, sample float64, alpha float64) float64 {
	return alpha*sample + (1-alpha)*old
}

// ObserveCall learns from a finished call's execution time. Failed calls are
// included: they occupied a worker for that long too.
func (e *Estimator) ObserveCall(t CallType, d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	if t == LLM {
		if !e.llmSeen {
			e.llmMeanMs = ms // the first sample seeds the average
			e.llmSeen = true
		} else {
			e.llmMeanMs = ewma(e.llmMeanMs, ms, e.cfg.Alpha)
		}
		e.llmObserved++
	} else {
		if !e.toolSeen {
			e.toolMeanMs = ms
			e.toolSeen = true
		} else {
			e.toolMeanMs = ewma(e.toolMeanMs, ms, e.cfg.Alpha)
		}
		e.toolObserved++
	}
}

// ObserveTrajectoryLength learns how many calls a completed trajectory used.
func (e *Estimator) ObserveTrajectoryLength(calls int) {
	if !e.lengthSeen {
		e.lengthMean = float64(calls)
		e.lengthSeen = true
		return
	}
	e.lengthMean = ewma(e.lengthMean, float64(calls), e.cfg.Alpha)
}

// HasTimeEstimates is true once at least one call of any type has finished.
func (e *Estimator) HasTimeEstimates() bool {
	return e.llmSeen || e.toolSeen
}

// TypeMeanMs is the expected execution time of one call of the given type.
// If only the other type has been observed, its average is borrowed; if
// neither has, the cold-start constant is used.
func (e *Estimator) TypeMeanMs(t CallType) float64 {
	if t == LLM && e.llmSeen {
		return e.llmMeanMs
	}
	if t == Tool && e.toolSeen {
		return e.toolMeanMs
	}
	if e.llmSeen {
		return e.llmMeanMs
	}
	if e.toolSeen {
		return e.toolMeanMs
	}
	return float64(e.cfg.ColdStartCallTime) / float64(time.Millisecond)
}

// callEstimateMs is the estimate for one known call: the agent's own hint if
// it gave one, otherwise the moving average for its type.
func (e *Estimator) callEstimateMs(c *Call) float64 {
	if c.EstimatedExecTime > 0 {
		return float64(c.EstimatedExecTime) / float64(time.Millisecond)
	}
	return e.TypeMeanMs(c.Type)
}

// llmFraction guesses what share of a trajectory's future calls are LLM
// calls: the share seen in this trajectory so far, or the global share, or
// one half when nothing is known.
func (e *Estimator) llmFraction(t *Trajectory) float64 {
	seen := t.LLMCalls + t.ToolCalls
	if seen > 0 {
		return float64(t.LLMCalls) / float64(seen)
	}
	global := e.llmObserved + e.toolObserved
	if global > 0 {
		return float64(e.llmObserved) / float64(global)
	}
	return 0.5
}

// EstimateTotalCalls is the best guess of the trajectory's final call count:
// the agent's hint if given, else the average length of completed
// trajectories, but never less than the calls already submitted.
func (e *Estimator) EstimateTotalCalls(t *Trajectory) float64 {
	total := 0.0
	if t.EstimatedTotalCalls > 0 {
		total = float64(t.EstimatedTotalCalls)
	} else if e.lengthSeen {
		total = e.lengthMean
	}
	if total < float64(t.SubmittedCalls) {
		total = float64(t.SubmittedCalls)
	}
	return total
}

// Update recomputes the trajectory's remaining calls and remaining work.
//
//	remaining work = sum of estimates of queued and running calls
//	               + (estimated future calls) x (expected time per call)
//
// where future calls = max(0, estimated total - calls submitted so far) and
// the expected time per call blends the LLM and tool averages by the
// trajectory's LLM share.
func (e *Estimator) Update(t *Trajectory) {
	known := 0.0
	for i := 0; i < len(t.Pending); i++ {
		known += e.callEstimateMs(t.Pending[i])
	}
	for i := 0; i < len(t.Active); i++ {
		known += e.callEstimateMs(t.Active[i])
	}

	future := e.EstimateTotalCalls(t) - float64(t.SubmittedCalls)
	if future < 0 {
		future = 0
	}
	p := e.llmFraction(t)
	perCall := p*e.TypeMeanMs(LLM) + (1-p)*e.TypeMeanMs(Tool)

	t.EstimatedRemainingCalls = float64(len(t.Pending)+len(t.Active)) + future
	t.EstimatedRemainingWork = known + future*perCall
	t.RemainingWorkFromCounts = !e.HasTimeEstimates()
}

// Snapshot of the learned values, for reports and tests.
type EstimatorState struct {
	LLMMeanMs, ToolMeanMs float64
	LengthMean            float64
	HasTime               bool
}

func (e *Estimator) State() EstimatorState {
	return EstimatorState{
		LLMMeanMs:  e.TypeMeanMs(LLM),
		ToolMeanMs: e.TypeMeanMs(Tool),
		LengthMean: e.lengthMean,
		HasTime:    e.HasTimeEstimates(),
	}
}
