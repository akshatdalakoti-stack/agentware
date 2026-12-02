package executor

import (
	"context"
	"errors"
	"hash/fnv"
	"math/rand/v2"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// MockConfig describes the simulated latency and failure behaviour.
// The defaults are benchmark parameters, not claims about production systems.
type MockConfig struct {
	Seed           uint64
	LLMMin, LLMMax time.Duration // uniform LLM latency range
	ToolMin        time.Duration // uniform tool latency range
	ToolMax        time.Duration
	LLMFailProb    float64 // probability that an LLM call fails
	ToolFailProb   float64
	// TimeScale multiplies every latency. 1.0 = the configured values;
	// 0.1 runs the same workload ten times faster.
	TimeScale float64
}

// DefaultMockConfig: LLM 100-500 ms, tool 20-200 ms, 2% failures.
func DefaultMockConfig() MockConfig {
	return MockConfig{
		Seed:         1,
		LLMMin:       100 * time.Millisecond,
		LLMMax:       500 * time.Millisecond,
		ToolMin:      20 * time.Millisecond,
		ToolMax:      200 * time.Millisecond,
		LLMFailProb:  0.02,
		ToolFailProb: 0.02,
		TimeScale:    1.0,
	}
}

// ErrMockFailure is returned for simulated failures.
var ErrMockFailure = errors.New("mock backend: simulated failure")

// MockBackend simulates LLM and tool calls by sleeping.
//
// Reproducibility: the latency and the failure outcome of a call depend only
// on (seed, trajectory ID, step, attempt), never on the order in which calls
// happen to be executed. Each call gets its own random generator seeded from
// a hash of those values. So FIFO, PriorityGate and TAS see exactly the same
// latency for the same call even though they run calls in different orders,
// and a re-run with the same seed sees the same values again.
type MockBackend struct {
	cfg MockConfig
}

// NewMockBackend builds a mock backend.
func NewMockBackend(cfg MockConfig) *MockBackend {
	if cfg.TimeScale <= 0 {
		cfg.TimeScale = 1
	}
	return &MockBackend{cfg: cfg}
}

// Draw returns the simulated latency and failure for a call without running
// it. The benchmark uses it to compute each trajectory's true service time.
func (m *MockBackend) Draw(trajectoryID string, step int, attempt int, t agent.CallType) (time.Duration, bool) {
	h := fnv.New64a()
	h.Write([]byte(trajectoryID))
	key := h.Sum64() ^ (uint64(step) << 32) ^ uint64(attempt) ^ (uint64(t) << 60)
	rng := rand.New(rand.NewPCG(m.cfg.Seed, key))

	lo, hi, fail := m.cfg.LLMMin, m.cfg.LLMMax, m.cfg.LLMFailProb
	if t == agent.Tool {
		lo, hi, fail = m.cfg.ToolMin, m.cfg.ToolMax, m.cfg.ToolFailProb
	}
	d := lo
	if hi > lo {
		d = lo + time.Duration(rng.Int64N(int64(hi-lo)+1))
	}
	d = time.Duration(float64(d) * m.cfg.TimeScale)
	failed := rng.Float64() < fail
	return d, failed
}

// Execute sleeps for the drawn latency, or returns early if ctx is cancelled.
func (m *MockBackend) Execute(ctx context.Context, c *agent.Call) (any, error) {
	d, failed := m.Draw(c.TrajectoryID, c.Step, c.Attempt, c.Type)
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	if failed {
		return nil, ErrMockFailure
	}
	return c.Type.String() + " ok", nil
}
