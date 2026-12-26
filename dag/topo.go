package dag

import (
	"fmt"
	"maps"
)

// GraphSnapshot is the result of SortAndSnapshot.
type GraphSnapshot struct {
	// Sorted is a valid topological ordering of all nodes: for every edge
	// A → B (B depends on A), A appears before B.
	Sorted []*Node
	// InDeg is a writable copy of each node's dependency count at the moment
	// of the snapshot. It is not mutated by the Kahn's algorithm run inside
	// SortAndSnapshot, so callers can use it directly as an in-flight counter.
	InDeg map[uint64]int
	// Dependents maps each node ID to the nodes that directly depend on it.
	// Equivalent to calling Dependents for every node but under a single lock.
	Dependents map[uint64][]*Node
}

// Sort returns all nodes in a valid topological order using Kahn's algorithm
// (O(V + E)), or returns ErrCycle if the graph is not acyclic.
//
// A topological ordering guarantees that for every edge A → B (B depends on A),
// A appears before B in the result.  The algorithm works in three phases:
//
// Phase 1 — seed the queue.
// Every node whose in-degree is 0 (no unmet dependencies) is immediately safe
// to visit and is placed into the queue.  The in-degree snapshot is a copy of
// the DAG's internal map, so the graph itself is never mutated.
//
// Phase 2 — BFS drain loop.
// Nodes are dequeued one at a time and appended to the result slice.  For each
// dequeued node, every dependent (node that listed it as a dependency) has its
// in-degree decremented by 1.  The moment a dependent's in-degree reaches 0,
// all of its prerequisites have been satisfied and it is added to the queue.
// Each node enters the queue exactly once — the instant its last dependency is
// resolved — which preserves the ordering invariant.
//
// Phase 3 — cycle detection.
// Nodes that form a cycle can never reach in-degree 0 because each is always
// waiting for another member of the same cycle to finish first.  If the result
// slice is shorter than the total node count, the missing nodes are part of a
// cycle and ErrCycle is returned.
//
// The entire graph state is snapshotted under a single read lock so concurrent
// AddNode/RemoveNode calls cannot produce an inconsistent view.
func (d *DAG) Sort() ([]*Node, error) {
	snap, err := d.SortAndSnapshot()
	if err != nil {
		return nil, err
	}

	return snap.Sorted, nil
}

// SortAndSnapshot returns a GraphSnapshot containing the topological order,
// per-node in-degree, and per-node dependents list — all captured under a
// single read lock.
//
// This is more efficient than calling Sort, InDegrees, and Dependents
// separately, and is intended for callers that need all three (e.g.
// Scheduler.Run), where separate calls would re-acquire the read lock each time.
//
// Returns ErrCycle if the graph is not acyclic.
func (d *DAG) SortAndSnapshot() (*GraphSnapshot, error) {
	d.mu.RLock()
	n := len(d.nodes)
	inDeg := maps.Clone(d.inDeg)
	dependents := make(map[uint64][]*Node, n)
	queue := make([]*Node, 0, n)

	// Phase 1 — seed the queue while copying the edges.
	for id, node := range d.nodes {
		if inDeg[id] == 0 {
			queue = append(queue, node)
		}

		if succIDs := d.adj[id]; len(succIDs) > 0 {
			nodes := make([]*Node, len(succIDs))
			for i, sid := range succIDs {
				nodes[i] = d.nodes[sid]
			}

			dependents[id] = nodes
		}
	}

	d.mu.RUnlock()

	// Run Kahn on a work copy so InDeg remains an unmodified snapshot for
	// the caller.
	inDegWork := maps.Clone(inDeg)

	// Phase 2 — BFS drain. Each node is enqueued once, in topological order, so
	// the drained queue is the result.
	head := 0

	for head < len(queue) {
		curr := queue[head]
		head++

		for _, succ := range dependents[curr.Task.ID()] {
			id := succ.Task.ID()
			inDegWork[id]--
			if inDegWork[id] == 0 {
				queue = append(queue, succ)
			}
		}
	}

	// Phase 3 — cycle detection.
	if len(queue) != n {
		return nil, fmt.Errorf("%w: %d node(s) involved", ErrCycle, n-len(queue))
	}

	return &GraphSnapshot{
		Sorted:     queue,
		InDeg:      inDeg,
		Dependents: dependents,
	}, nil
}
