package executor

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

// BenchmarkEngineCalls measures end-to-end engine throughput with a backend
// that returns immediately: submission, scheduling, dispatch, result
// delivery. ns/op is per call.
func BenchmarkEngineCalls(b *testing.B) {
	instant := BackendFunc(func(ctx context.Context, c *agent.Call) (any, error) { return nil, nil })
	for _, pm := range []string{"fifo", "prioritygate", "tas"} {
		b.Run(pm, func(b *testing.B) {
			var p scheduler.Policy
			switch pm {
			case "fifo":
				p = scheduler.NewFIFO()
			case "prioritygate":
				p = scheduler.NewPriorityGate(scheduler.DefaultPriorityGateConfig(), time.Now())
			default:
				p = scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now())
			}
			e := New(Config{Workers: 8}, p, instant)
			e.Start(context.Background())
			defer e.Shutdown(context.Background())
			const agents = 64
			perAgent := b.N/agents + 1
			b.ResetTimer()
			var wg sync.WaitGroup
			for a := 0; a < agents; a++ {
				wg.Add(1)
				go func(a int) {
					defer wg.Done()
					id, _ := e.CreateTrajectory(agent.TrajectorySpec{ID: fmt.Sprintf("a%d", a)})
					for i := 0; i < perAgent; i++ {
						ch, err := e.Submit(id, agent.CallSpec{Step: i})
						if err != nil {
							b.Error(err)
							return
						}
						<-ch
					}
					e.Complete(id)
				}(a)
			}
			wg.Wait()
		})
	}
}
