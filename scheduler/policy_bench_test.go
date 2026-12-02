package scheduler

import (
	"fmt"
	"testing"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// BenchmarkPolicyCycle measures one full scheduling cycle per iteration
// (CallReady + Next + CallStarted + CallFinished) with n trajectories
// runnable at all times. This is the policy's own cost, without the engine
// lock or the clock readings the in-run overhead figure includes.
func BenchmarkPolicyCycle(b *testing.B) {
	for _, n := range []int{10, 100, 1000, 10000} {
		for _, name := range []string{"fifo", "prioritygate", "tas"} {
			b.Run(fmt.Sprintf("%s/runnable=%d", name, n), func(b *testing.B) {
				now := base
				var p Policy
				switch name {
				case "fifo":
					p = NewFIFO()
				case "prioritygate":
					p = NewPriorityGate(DefaultPriorityGateConfig(), now)
				default:
					p = NewTrajectoryPolicy(DefaultTASConfig(), now)
				}
				tenants := []string{"support", "legal", "engineering", "analytics"}
				trajs := map[string]*agent.Trajectory{}
				for i := 0; i < n; i++ {
					tr := agent.NewTrajectory(agent.TrajectorySpec{ID: fmt.Sprintf("t%d", i), Tenant: tenants[i%4], BasePriority: float64(1 + i%4), EstimatedTotalCalls: 5 + i%16}, 1, now)
					tr.EstimatedRemainingWork = float64(100 + (i*7919)%3000)
					trajs[tr.ID] = tr
					c := &agent.Call{Type: agent.LLM}
					tr.AddCall(c, now)
					p.CallReady(tr, c, now)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					now = now.Add(time.Microsecond)
					c := p.Next(now)
					tr := trajs[c.TrajectoryID]
					tr.Dispatch(c, now)
					p.CallStarted(tr, c, now)
					tr.Finish(c, nil, nil, now)
					p.CallFinished(tr, c, now)
					nc := &agent.Call{Type: agent.Tool}
					tr.AddCall(nc, now)
					p.CallReady(tr, nc, now)
				}
			})
		}
	}
}
