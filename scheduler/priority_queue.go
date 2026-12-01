package scheduler

import (
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// tasEntry is TAS's bookkeeping for one trajectory.
type tasEntry struct {
	t          *agent.Trajectory
	key        float64   // R/w + alpha*readySince, smaller runs first
	readySince time.Time // when its current call became runnable
	keyIndex   int       // position in byKey heap, -1 if not in it
	ageIndex   int       // position in byAge heap, -1 if not in it
	queued     int       // calls of this trajectory waiting in the policy
}

func (e *tasEntry) inHeaps() bool { return e.keyIndex >= 0 }

// keyHeap orders runnable trajectories by scheduling key. It implements
// container/heap.Interface.
//
// Ties (equal keys) are broken by higher progress first, then older
// trajectory, then ID, so the order is fully deterministic.
type keyHeap []*tasEntry

func (h keyHeap) Len() int { return len(h) }

func (h keyHeap) Less(i, j int) bool {
	a := h[i]
	b := h[j]
	if a.key != b.key {
		return a.key < b.key
	}
	pa := a.t.Progress()
	pb := b.t.Progress()
	if pa != pb {
		return pa > pb
	}
	if !a.t.CreatedAt.Equal(b.t.CreatedAt) {
		return a.t.CreatedAt.Before(b.t.CreatedAt)
	}
	return a.t.ID < b.t.ID
}

func (h keyHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].keyIndex = i
	h[j].keyIndex = j
}

func (h *keyHeap) Push(x any) {
	e := x.(*tasEntry)
	e.keyIndex = len(*h)
	*h = append(*h, e)
}

func (h *keyHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.keyIndex = -1
	*h = old[:n-1]
	return e
}

// ageHeap orders the same trajectories by how long they have been runnable,
// oldest first. TAS only looks at its top, to enforce the maximum wait.
type ageHeap []*tasEntry

func (h ageHeap) Len() int { return len(h) }

func (h ageHeap) Less(i, j int) bool {
	a := h[i]
	b := h[j]
	if !a.readySince.Equal(b.readySince) {
		return a.readySince.Before(b.readySince)
	}
	if a.key != b.key {
		return a.key < b.key
	}
	return a.t.ID < b.t.ID
}

func (h ageHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].ageIndex = i
	h[j].ageIndex = j
}

func (h *ageHeap) Push(x any) {
	e := x.(*tasEntry)
	e.ageIndex = len(*h)
	*h = append(*h, e)
}

func (h *ageHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.ageIndex = -1
	*h = old[:n-1]
	return e
}
