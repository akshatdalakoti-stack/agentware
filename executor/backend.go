// Package executor runs calls: the Backend interface, a mock backend, and
// the Engine (trajectory manager + worker pool) that connects agents, a
// scheduling policy and a backend.
package executor

import (
	"context"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// Backend executes one call. Implementations must return promptly when ctx
// is cancelled. A real LLM client or tool runner can replace the mock by
// implementing this interface.
type Backend interface {
	Execute(ctx context.Context, c *agent.Call) (output any, err error)
}

// BackendFunc adapts a function to the Backend interface.
type BackendFunc func(ctx context.Context, c *agent.Call) (any, error)

func (f BackendFunc) Execute(ctx context.Context, c *agent.Call) (any, error) {
	return f(ctx, c)
}
