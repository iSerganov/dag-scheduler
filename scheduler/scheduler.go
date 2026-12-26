// Package scheduler provides a DAG-based parallel task runner.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/iSerganov/dag-scheduler/dag"
)

// ErrExhausted is returned by RunNext when no task is ready to run.
var ErrExhausted = errors.New("scheduler: no remaining tasks")

// ErrTaskInProgress is returned by RunNext when a previous task is still running.
var ErrTaskInProgress = errors.New("scheduler: task in progress")

var errGoexit = errors.New("task called runtime.Goexit")

// PanicError is the error Run and RunNext report for a task that panicked.
type PanicError struct {
	// Value is the value passed to panic.
	Value any
	// Stack is the stack trace captured when the panic was recovered.
	Stack []byte
}

// Error returns the panic value without the stack trace.
func (e *PanicError) Error() string {
	return fmt.Sprintf("panicked: %v", e.Value)
}

// Unwrap returns the panic value if it is an error, and nil otherwise.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)

	return err
}

// stepState holds the mutable state used by RunNext between calls.
type stepState struct {
	counters map[uint64]int
	queue    []*dag.Node
	failed   []*dag.Node // queued again by the next AddTask
}

// Scheduler builds a DAG of tasks and executes them with maximum parallelism:
// a task starts as soon as all its declared dependencies finish.
type Scheduler struct {
	mu      sync.Mutex
	d       *dag.DAG
	step    *stepState  // nil until the first RunNext call; extended by AddTask
	running atomic.Bool // true while a RunNext task is executing
}

// New returns a ready-to-use Scheduler.
func New() *Scheduler {
	return &Scheduler{d: dag.New()}
}

// AddTask registers t with an optional list of dependency tasks.
// Every dependency must have been added before the task that depends on it.
// Registering a duplicate task ID returns an error wrapping dag.ErrNodeExists,
// and referencing an unregistered dependency one wrapping dag.ErrNodeNotFound;
// the Scheduler remains usable after such an error.
// Returns an error if t or any dep is nil.
func (s *Scheduler) AddTask(t dag.Task, deps ...dag.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := &dag.Node{Task: t, Deps: deps}

	err := s.d.AddNode(n)
	if err != nil {
		return fmt.Errorf("scheduler: %w", err)
	}

	if s.step != nil {
		s.step.add(n)
	}

	return nil
}

// ExecutionPlan returns the tasks in the order they will be executed, as
// strings of the form "<id>: <name>". The ordering is a valid topological sort
// of the DAG; tasks with no dependency relationship may appear in any relative
// order. Returns an error if the graph contains a cycle.
func (s *Scheduler) ExecutionPlan() ([]string, error) {
	sorted, err := s.d.Sort()
	if err != nil {
		return nil, err
	}

	plan := make([]string, len(sorted))
	for i, n := range sorted {
		plan[i] = fmt.Sprintf("%d: %s", n.Task.ID(), n.Task.Name())
	}

	return plan, nil
}

// Run validates the DAG for cycles and then executes all tasks concurrently
// respecting dependency order.
//
// Returns ErrTaskInProgress immediately if a RunNext task is currently executing.
// Task errors are joined with errors.Join, in the order they occurred, and
// returned after the graph fully drains. Each names the task that failed.
// When a task fails (returns an error or panics), its direct and transitive
// dependents are skipped; tasks that do not depend on it still run.
// When ctx is cancelled, tasks that have not started yet are skipped, and Run
// returns ctx.Err() unless a task failed.
func (s *Scheduler) Run(ctx context.Context) error {
	if !s.running.CompareAndSwap(false, true) {
		return ErrTaskInProgress
	}
	defer s.running.Store(false)

	snap, err := s.d.SortAndSnapshot()
	if err != nil {
		return err
	}

	e := newExecution(snap)

	// Pick roots from the snapshot: a task started earlier in this loop may
	// already have dropped a dependent's live counter to zero and started it.
	for _, n := range snap.Sorted {
		if snap.InDeg[n.Task.ID()] == 0 {
			e.start(ctx, n)
		}
	}

	e.wg.Wait()

	if len(e.errs) == 0 && e.cancelled.Load() {
		return ctx.Err()
	}

	return errors.Join(e.errs...)
}

// RunNext executes exactly one task that is currently ready (all dependencies
// satisfied) and returns. Repeated calls step through the DAG one task at a
// time in dependency order; any valid topological ordering may be produced when
// multiple tasks are ready simultaneously.
//
// Returns ErrTaskInProgress immediately if called while a previous RunNext task
// is still executing.
// Returns ErrExhausted when no task is ready: every task has been executed, or
// every remaining task depends on a failed one.
// Returns ctx.Err() without running a task if ctx is already cancelled; the next
// call with a live context runs that task.
// Returns the task's error if the task fails (returns an error or panics). As in
// Run, a failed task's dependents are skipped: the failed task stays registered
// and its dependents are not queued, while independent tasks stay runnable. A
// later Run, or RunNext after the next AddTask, runs the failed task again.
func (s *Scheduler) RunNext(ctx context.Context) error {
	if !s.running.CompareAndSwap(false, true) {
		return ErrTaskInProgress
	}
	defer s.running.Store(false)

	s.mu.Lock()

	if s.step == nil {
		snap, err := s.d.SortAndSnapshot()
		if err != nil {
			s.mu.Unlock()

			return err
		}

		st := &stepState{counters: snap.InDeg}
		for _, n := range snap.Sorted {
			if st.counters[n.Task.ID()] == 0 {
				st.queue = append(st.queue, n)
			}
		}

		s.step = st
	}

	if len(s.step.queue) == 0 {
		s.mu.Unlock()

		return ErrExhausted
	}

	if ctx.Err() != nil {
		s.mu.Unlock()

		return ctx.Err()
	}

	n := s.step.queue[0]
	s.step.queue[0] = nil
	s.step.queue = s.step.queue[1:]

	s.mu.Unlock()

	succeeded := false

	// Deferred so that a task calling runtime.Goexit is recorded as failed too.
	defer func() { s.finishStep(n, succeeded) }()

	err := runTask(ctx, n.Task)
	succeeded = err == nil

	return err
}

func (s *Scheduler) finishStep(n *dag.Node, succeeded bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !succeeded {
		s.step.failed = append(s.step.failed, n)

		return
	}

	id := n.Task.ID()
	dependents := s.d.Dependents(id)
	// Remove the completed node so Run sees only the remaining work.
	s.d.RemoveNode(id)
	delete(s.step.counters, id)

	for _, dep := range dependents {
		depID := dep.Task.ID()
		s.step.counters[depID]--
		if s.step.counters[depID] == 0 {
			s.step.queue = append(s.step.queue, dep)
		}
	}
}

func (st *stepState) add(n *dag.Node) {
	st.counters[n.Task.ID()] = len(n.Deps)
	if len(n.Deps) == 0 {
		st.queue = append(st.queue, n)
	}

	st.queue = append(st.queue, st.failed...)
	st.failed = nil
}

type nodeState struct {
	pending  atomic.Int32
	poisoned atomic.Bool // a dependency failed or was skipped
}

type execution struct {
	dependents map[uint64][]*dag.Node
	states     map[uint64]*nodeState
	wg         sync.WaitGroup
	cancelled  atomic.Bool
	mu         sync.Mutex
	errs       []error
}

func newExecution(snap *dag.GraphSnapshot) *execution {
	backing := make([]nodeState, len(snap.InDeg))
	e := &execution{
		dependents: snap.Dependents,
		states:     make(map[uint64]*nodeState, len(snap.InDeg)),
	}

	i := 0
	for id, deg := range snap.InDeg {
		backing[i].pending.Store(int32(deg))
		e.states[id] = &backing[i]
		i++
	}

	return e
}

func (e *execution) start(ctx context.Context, n *dag.Node) {
	e.wg.Go(func() { e.runNode(ctx, n) })
}

func (e *execution) runNode(ctx context.Context, n *dag.Node) {
	if ctx.Err() != nil {
		e.cancelled.Store(true)
		e.release(ctx, n, true)

		return
	}

	if e.states[n.Task.ID()].poisoned.Load() {
		e.release(ctx, n, true)

		return
	}

	var err error

	// If the task calls runtime.Goexit, runTask never returns and only deferred
	// calls still run, so exited stays true.
	exited := true

	defer func() {
		if exited {
			err = taskError(n.Task, errGoexit)
		}

		if err != nil {
			e.addError(err)
		}

		e.release(ctx, n, err != nil)
	}()

	err = runTask(ctx, n.Task)
	exited = false
}

func (e *execution) addError(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.errs = append(e.errs, err)
}

func (e *execution) release(ctx context.Context, n *dag.Node, poison bool) {
	for _, dep := range e.dependents[n.Task.ID()] {
		st := e.states[dep.Task.ID()]
		// Mark before decrementing, so the dependent sees it when it starts.
		if poison {
			st.poisoned.Store(true)
		}

		if st.pending.Add(-1) == 0 {
			e.start(ctx, dep)
		}
	}
}

func runTask(ctx context.Context, t dag.Task) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r, Stack: debug.Stack()}
		}

		if err != nil {
			err = taskError(t, err)
		}
	}()

	return t.Run(ctx)
}

func taskError(t dag.Task, err error) error {
	return fmt.Errorf("scheduler: task %q (id=%d): %w", t.Name(), t.ID(), err)
}
