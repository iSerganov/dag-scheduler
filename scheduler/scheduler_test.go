package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/iSerganov/dag-scheduler/dag"
	"github.com/iSerganov/dag-scheduler/scheduler"
)

type SchedulerSuite struct {
	suite.Suite
}

func TestSchedulerSuite(t *testing.T) {
	t.Parallel()
	suite.Run(t, new(SchedulerSuite))
}

// ── Run ──────────────────────────────────────────────────────────────────────

func (s *SchedulerSuite) TestRun_LinearChain() {
	sch := scheduler.New()
	var order []string
	var mu sync.Mutex

	a := dag.Func(1, "a", func(_ context.Context) error {
		mu.Lock()
		order = append(order, "a")
		mu.Unlock()

		return nil
	})
	b := dag.Func(2, "b", func(_ context.Context) error {
		mu.Lock()
		order = append(order, "b")
		mu.Unlock()

		return nil
	})
	c := dag.Func(3, "c", func(_ context.Context) error {
		mu.Lock()
		order = append(order, "c")
		mu.Unlock()

		return nil
	})

	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)
	s.mustAdd(sch, c, b)

	s.Require().NoError(sch.Run(context.Background()))
	s.Equal([]string{"a", "b", "c"}, order)
}

func (s *SchedulerSuite) TestRun_ParallelBranches() {
	// a → b
	// a → c
	// b, c → d
	sch := scheduler.New()
	const delay = 20 * time.Millisecond
	var bStart, cStart time.Time
	var mu sync.Mutex

	a := dag.Func(1, "a", func(_ context.Context) error { return nil })
	b := dag.Func(2, "b", func(_ context.Context) error {
		mu.Lock()
		bStart = time.Now()
		mu.Unlock()
		time.Sleep(delay)

		return nil
	})
	c := dag.Func(3, "c", func(_ context.Context) error {
		mu.Lock()
		cStart = time.Now()
		mu.Unlock()
		time.Sleep(delay)

		return nil
	})
	d := dag.Func(4, "d", func(_ context.Context) error { return nil })

	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)
	s.mustAdd(sch, c, a)
	s.mustAdd(sch, d, b, c)

	start := time.Now()
	s.Require().NoError(sch.Run(context.Background()))
	elapsed := time.Since(start)

	mu.Lock()
	skew := bStart.Sub(cStart)
	if skew < 0 {
		skew = -skew
	}
	mu.Unlock()
	s.LessOrEqual(skew, 5*time.Millisecond, "b and c should start in parallel")
	s.LessOrEqual(elapsed, 3*delay, "total time should be ≈ one delay, not two")
}

func (s *SchedulerSuite) TestRun_TaskError_PropagatesAndSkipsDependents() {
	sch := scheduler.New()
	boom := errors.New("boom")
	var ran atomic.Bool

	a := dag.Func(1, "a", func(_ context.Context) error { return boom })
	b := dag.Func(2, "b", func(_ context.Context) error {
		ran.Store(true)

		return nil
	})

	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)

	s.ErrorIs(sch.Run(context.Background()), boom)
	s.False(ran.Load(), "dependent task should have been skipped after error")
}

func (s *SchedulerSuite) TestRun_ContextCancellation() {
	sch := scheduler.New()
	ctx, cancel := context.WithCancel(context.Background())

	a := dag.Func(1, "a", func(_ context.Context) error {
		cancel()

		return nil
	})
	b := dag.Func(2, "b", func(_ context.Context) error {
		s.Fail("b should not run after context cancellation")

		return nil
	})

	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)
	s.ErrorIs(sch.Run(ctx), context.Canceled)
}

func (s *SchedulerSuite) TestRun_ContextCancelledByLastTask_ReturnsNil() {
	sch := scheduler.New()
	ctx, cancel := context.WithCancel(context.Background())
	s.mustAdd(sch, dag.Func(1, "a", func(_ context.Context) error {
		cancel()

		return nil
	}))

	s.NoError(sch.Run(ctx), "every task ran, so cancellation skipped nothing")
}

func (s *SchedulerSuite) TestRun_ManyRoots_RunsEachTaskOnceAfterItsDependencies() {
	const (
		trials = 50
		roots  = 200
	)

	for range trials {
		sch := scheduler.New()
		var slowDone, startedEarly atomic.Bool
		var bRuns, cRuns atomic.Int32

		a := dag.Func(1, "a", func(_ context.Context) error { return nil })
		slow := dag.Func(2, "slow", func(_ context.Context) error {
			time.Sleep(2 * time.Millisecond)
			slowDone.Store(true)

			return nil
		})
		b := dag.Func(3, "b", func(_ context.Context) error {
			bRuns.Add(1)

			return nil
		})
		c := dag.Func(4, "c", func(_ context.Context) error {
			cRuns.Add(1)
			if !slowDone.Load() {
				startedEarly.Store(true)
			}

			return nil
		})

		s.mustAdd(sch, a)
		s.mustAdd(sch, slow)
		for i := range uint64(roots) {
			s.mustAdd(sch, dag.Func(100+i, "root", func(_ context.Context) error { return nil }))
		}
		s.mustAdd(sch, b, a)
		s.mustAdd(sch, c, b, slow)

		s.Require().NoError(sch.Run(context.Background()))
		s.Require().EqualValues(1, bRuns.Load(), "b must run exactly once")
		s.Require().EqualValues(1, cRuns.Load(), "c must run exactly once")
		s.Require().False(startedEarly.Load(), "c must wait for slow")
	}
}

func (s *SchedulerSuite) TestFailedTask_SkipsOnlyItsDependents() {
	boom := errors.New("boom")
	runAll := func(sch *scheduler.Scheduler) error {
		return sch.Run(context.Background())
	}
	stepAll := func(sch *scheduler.Scheduler) error {
		var first error
		for {
			err := sch.RunNext(context.Background())
			if errors.Is(err, scheduler.ErrExhausted) {
				return first
			}
			if first == nil {
				first = err
			}
		}
	}

	tests := []struct {
		name    string
		execute func(*scheduler.Scheduler) error
		fail    func(context.Context) error
		wantErr string
	}{
		{"Run with task returning error", runAll, func(context.Context) error { return boom }, "boom"},
		{"Run with task panicking", runAll, func(context.Context) error { panic("kaboom") }, "panicked: kaboom"},
		{"Run with task calling Goexit", runAll, func(context.Context) error {
			runtime.Goexit()

			return nil
		}, "called runtime.Goexit"},
		{"RunNext with task returning error", stepAll, func(context.Context) error { return boom }, "boom"},
		{"RunNext with task panicking", stepAll, func(context.Context) error { panic("kaboom") }, "panicked: kaboom"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			sch := scheduler.New()
			var childRan, grandchildRan, unrelatedRan atomic.Bool
			mark := func(ran *atomic.Bool) func(context.Context) error {
				return func(context.Context) error {
					ran.Store(true)

					return nil
				}
			}

			bad := dag.Func(1, "bad", tt.fail)
			child := dag.Func(2, "child", mark(&childRan))
			grandchild := dag.Func(3, "grandchild", mark(&grandchildRan))
			other := dag.Func(4, "other", func(context.Context) error {
				time.Sleep(10 * time.Millisecond)

				return nil
			})
			unrelated := dag.Func(5, "unrelated", mark(&unrelatedRan))

			s.mustAdd(sch, bad)
			s.mustAdd(sch, child, bad)
			s.mustAdd(sch, grandchild, child)
			s.mustAdd(sch, other)
			s.mustAdd(sch, unrelated, other)

			s.Require().ErrorContains(tt.execute(sch), tt.wantErr)
			s.False(childRan.Load(), "child of the failed task must be skipped")
			s.False(grandchildRan.Load(), "grandchild of the failed task must be skipped")
			s.True(unrelatedRan.Load(), "tasks independent of the failure must run")
		})
	}
}

func (s *SchedulerSuite) TestRun_SeveralFailures_ReturnsEachWithItsTask() {
	sch := scheduler.New()
	boom, bang := errors.New("boom"), errors.New("bang")
	s.mustAdd(sch, dag.Func(1, "fetch", func(_ context.Context) error { return boom }))
	s.mustAdd(sch, dag.Func(2, "lint", func(_ context.Context) error { return bang }))

	err := sch.Run(context.Background())
	s.Require().ErrorIs(err, boom)
	s.Require().ErrorIs(err, bang)
	s.ErrorContains(err, `scheduler: task "fetch" (id=1): boom`)
	s.ErrorContains(err, `scheduler: task "lint" (id=2): bang`)
}

func (s *SchedulerSuite) TestTaskPanic_ReturnsPanicError() {
	boom := errors.New("boom")

	tests := []struct {
		name     string
		execute  func(*scheduler.Scheduler, context.Context) error
		value    any
		wantText string
		wantIs   error
	}{
		{"Run with error value", (*scheduler.Scheduler).Run, boom, "panicked: boom", boom},
		{"Run with string value", (*scheduler.Scheduler).Run, "oops", "panicked: oops", nil},
		{"RunNext with error value", (*scheduler.Scheduler).RunNext, boom, "panicked: boom", boom},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			sch := scheduler.New()
			s.mustAdd(sch, dag.Func(1, "p", func(_ context.Context) error { panic(tt.value) }))

			err := tt.execute(sch, context.Background())
			s.Require().EqualError(err, `scheduler: task "p" (id=1): `+tt.wantText)

			var panicErr *scheduler.PanicError
			s.Require().ErrorAs(err, &panicErr)
			s.Equal(tt.value, panicErr.Value)
			s.Contains(string(panicErr.Stack), "TestTaskPanic_ReturnsPanicError", "stack must show where the task panicked")

			if tt.wantIs != nil {
				s.ErrorIs(err, tt.wantIs)
			}
		})
	}
}

func (s *SchedulerSuite) TestRun_Empty() {
	s.NoError(scheduler.New().Run(context.Background()))
}

func (s *SchedulerSuite) TestRun_SingleTask() {
	sch := scheduler.New()
	ran := false
	s.mustAdd(sch, dag.Func(1, "only", func(_ context.Context) error {
		ran = true

		return nil
	}))
	s.Require().NoError(sch.Run(context.Background()))
	s.True(ran)
}

func (s *SchedulerSuite) TestRun_TaskInProgress() {
	sch := scheduler.New()
	started := make(chan struct{})
	unblock := make(chan struct{})

	s.mustAdd(sch, dag.Func(1, "a", func(_ context.Context) error {
		close(started)
		<-unblock

		return nil
	}))

	go sch.Run(context.Background()) //nolint:errcheck
	<-started

	s.ErrorIs(sch.Run(context.Background()), scheduler.ErrTaskInProgress, "Run during Run")
	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrTaskInProgress, "RunNext during Run")
	close(unblock)
}

// ── AddTask ───────────────────────────────────────────────────────────────────

func (s *SchedulerSuite) TestAddTask_NilTask() {
	s.Error(scheduler.New().AddTask(nil), "expected error for nil task")
}

func (s *SchedulerSuite) TestAddTask_NilDep() {
	sch := scheduler.New()
	a := dag.Func(1, "a", func(_ context.Context) error { return nil })
	s.mustAdd(sch, a)
	s.Error(sch.AddTask(dag.Func(2, "b", func(_ context.Context) error { return nil }), nil),
		"expected error for nil dependency")
}

func (s *SchedulerSuite) TestAddTask_DuplicateID() {
	sch := scheduler.New()
	a := dag.Func(1, "a", func(_ context.Context) error { return nil })
	s.mustAdd(sch, a)
	s.ErrorIs(sch.AddTask(a), dag.ErrNodeExists)
}

func (s *SchedulerSuite) TestAddTask_UnknownDependency() {
	sch := scheduler.New()
	ghost := dag.Func(99, "ghost", func(_ context.Context) error { return nil })
	a := dag.Func(1, "a", func(_ context.Context) error { return nil })
	s.ErrorIs(sch.AddTask(a, ghost), dag.ErrNodeNotFound)
}

// ── RunNext ───────────────────────────────────────────────────────────────────

func (s *SchedulerSuite) TestRunNext_LinearChain() {
	sch := scheduler.New()
	var order []string

	a := dag.Func(1, "a", func(_ context.Context) error {
		order = append(order, "a")

		return nil
	})
	b := dag.Func(2, "b", func(_ context.Context) error {
		order = append(order, "b")

		return nil
	})
	c := dag.Func(3, "c", func(_ context.Context) error {
		order = append(order, "c")

		return nil
	})

	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)
	s.mustAdd(sch, c, b)

	for i := range 3 {
		s.Require().NoError(sch.RunNext(context.Background()), "step %d", i)
	}
	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
	s.Equal([]string{"a", "b", "c"}, order)
}

func (s *SchedulerSuite) TestRunNext_ExhaustedOnEmpty() {
	s.ErrorIs(scheduler.New().RunNext(context.Background()), scheduler.ErrExhausted)
}

func (s *SchedulerSuite) TestRunNext_CancelledContext_KeepsTaskQueued() {
	sch := scheduler.New()
	var order []string
	record := func(name string) func(context.Context) error {
		return func(ctx context.Context) error {
			order = append(order, name)

			return ctx.Err()
		}
	}

	a := dag.Func(1, "a", record("a"))
	s.mustAdd(sch, a)
	s.mustAdd(sch, dag.Func(2, "b", record("b")), a)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Require().ErrorIs(sch.RunNext(ctx), context.Canceled)
	s.Empty(order, "no task may run with a cancelled context")

	s.Require().NoError(sch.RunNext(context.Background()))
	s.Require().NoError(sch.RunNext(context.Background()))
	s.Equal([]string{"a", "b"}, order)
	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
}

func (s *SchedulerSuite) TestRunNext_FailedTask_IsRetriedByRun() {
	sch := scheduler.New()
	boom := errors.New("boom")
	attempts := 0
	bRan := false

	a := dag.Func(1, "a", func(_ context.Context) error {
		attempts++
		if attempts == 1 {
			return boom
		}

		return nil
	})
	b := dag.Func(2, "b", func(_ context.Context) error {
		bRan = true

		return nil
	})

	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)

	s.ErrorIs(sch.RunNext(context.Background()), boom)
	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
	s.False(bRan, "b must stay blocked by the failed a")

	s.Require().NoError(sch.Run(context.Background()))
	s.Equal(2, attempts)
	s.True(bRan)
}

func (s *SchedulerSuite) TestRunNext_AddTaskWhileDependencyRuns() {
	boom := errors.New("boom")

	tests := []struct {
		name       string
		firstTry   func() error
		addAnother bool
		wantOrder  []string
	}{
		{"dependency succeeds", func() error { return nil }, false, []string{"a", "b"}},
		{"dependency fails and is never retried", func() error { return boom }, false, []string{"a"}},
		{"dependency fails and AddTask retries it", func() error { return boom }, true, []string{"a", "c", "a", "b"}},
		{"dependency calls Goexit and AddTask retries it", func() error {
			runtime.Goexit()

			return nil
		}, true, []string{"a", "c", "a", "b"}},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			sch := scheduler.New()
			var order []string
			var a dag.Task
			record := func(name string) func(context.Context) error {
				return func(context.Context) error {
					order = append(order, name)

					return nil
				}
			}

			firstTry := true
			a = dag.Func(1, "a", func(context.Context) error {
				order = append(order, "a")
				if !firstTry {
					return nil
				}
				firstTry = false
				s.NoError(sch.AddTask(dag.Func(2, "b", record("b")), a))

				return tt.firstTry()
			})
			s.mustAdd(sch, a)

			// Goexit ends the goroutine that called RunNext, so give it its own.
			var wg sync.WaitGroup
			wg.Go(func() { _ = sch.RunNext(context.Background()) })
			wg.Wait()

			if tt.addAnother {
				s.mustAdd(sch, dag.Func(3, "c", record("c")))
			}

			for range len(tt.wantOrder) - 1 {
				s.Require().NoError(sch.RunNext(context.Background()))
			}
			s.Require().ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
			s.Equal(tt.wantOrder, order)
		})
	}
}

func (s *SchedulerSuite) TestRunNext_ReusedIDOfFinishedTask() {
	sch := scheduler.New()
	runs := 0
	for range 2 {
		s.mustAdd(sch, dag.Func(1, "a", func(context.Context) error {
			runs++

			return nil
		}))
		s.Require().NoError(sch.RunNext(context.Background()))
	}

	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
	s.Equal(2, runs)
}

func (s *SchedulerSuite) TestRunNext_ConcurrentAddTask_NoRace() {
	sch := scheduler.New()

	started := make(chan struct{})
	proceed := make(chan struct{})

	a := dag.Func(1, "a", func(_ context.Context) error {
		close(started)
		<-proceed

		return nil
	})
	s.mustAdd(sch, a)

	runErr := make(chan error, 1)

	go func() {
		runErr <- sch.RunNext(context.Background())
	}()

	<-started

	extra := dag.Func(2, "extra", func(_ context.Context) error { return nil })
	s.Require().NoError(sch.AddTask(extra))

	close(proceed)
	s.Require().NoError(<-runErr, "RunNext must not panic or error after concurrent AddTask")

	// Both 'extra' and any unblocked dependents of 'a' must still be runnable.
	s.NoError(sch.RunNext(context.Background()))
	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
}

func (s *SchedulerSuite) TestRunNext_TaskInProgress() {
	sch := scheduler.New()
	started := make(chan struct{})
	unblock := make(chan struct{})

	s.mustAdd(sch, dag.Func(1, "a", func(_ context.Context) error {
		close(started)
		<-unblock

		return nil
	}))

	go sch.RunNext(context.Background()) //nolint:errcheck
	<-started

	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrTaskInProgress)
	close(unblock)
}

func (s *SchedulerSuite) TestRunNext_ThenRun_DoesNotRepeatTasks() {
	sch := scheduler.New()
	var mu sync.Mutex
	executed := []string{}
	record := func(name string) func(context.Context) error {
		return func(_ context.Context) error {
			mu.Lock()
			executed = append(executed, name)
			mu.Unlock()

			return nil
		}
	}

	// a -> b -> c -> d
	a := dag.Func(1, "a", record("a"))
	b := dag.Func(2, "b", record("b"))
	c := dag.Func(3, "c", record("c"))
	d := dag.Func(4, "d", record("d"))
	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)
	s.mustAdd(sch, c, b)
	s.mustAdd(sch, d, c)

	// Step through the first two tasks manually.
	s.Require().NoError(sch.RunNext(context.Background())) // runs a
	s.Require().NoError(sch.RunNext(context.Background())) // runs b

	// Run should complete only the remaining tasks: c and d.
	s.Require().NoError(sch.Run(context.Background()))

	s.Equal([]string{"a", "b", "c", "d"}, executed,
		"each task must be executed exactly once")
}

func (s *SchedulerSuite) TestRunNext_IncludesTaskAddedBetweenSteps() {
	sch := scheduler.New()
	a := dag.Func(1, "a", func(_ context.Context) error { return nil })
	b := dag.Func(2, "b", func(_ context.Context) error { return nil })
	s.mustAdd(sch, a)
	s.mustAdd(sch, b, a)

	// Run a; b becomes ready.
	s.Require().NoError(sch.RunNext(context.Background()))

	// Add an independent task; the next RunNext calls must include it.
	c := dag.Func(3, "c", func(_ context.Context) error { return nil })
	s.mustAdd(sch, c)

	// Two tasks remain (b and c); both should run without error.
	s.NoError(sch.RunNext(context.Background()))
	s.NoError(sch.RunNext(context.Background()))
	s.ErrorIs(sch.RunNext(context.Background()), scheduler.ErrExhausted)
}

// ── ExecutionPlan ─────────────────────────────────────────────────────────────

// TestExecutionPlan_Complex builds a 17-task build-pipeline DAG and verifies
// that ExecutionPlan returns every task in a valid dependency order.
//
// Dependency graph (→ means "depends on"):
//
//	Stage 0 — roots
//	  1:init-config
//	  2:fetch-deps
//	  3:fetch-assets
//	  4:fetch-schema
//
//	Stage 1
//	  5:validate-config  → 1
//	  6:compile-core     → 1, 2
//	  7:gen-types        → 2, 4
//	  8:process-assets   → 1, 3
//
//	Stage 2
//	  9:lint             → 5, 6
//	  10:compile-plugins → 2, 6, 7         (3 deps)
//	  11:optimize-assets → 7, 8
//
//	Stage 3
//	  12:test-unit       → 9, 10
//	  13:test-integ      → 7, 10, 11       (3 deps)
//	  14:bundle          → 6, 10, 11       (3 deps)
//
//	Stage 4
//	  15:sign            → 9, 12, 13, 14   (4 deps)
//	  16:publish         → 15
//	  17:notify          → 13, 16
func (s *SchedulerSuite) TestExecutionPlan_Complex() {
	noop := func(_ context.Context) error { return nil }

	// Stage 0 — roots
	initConfig := dag.Func(1, "init-config", noop)
	fetchDeps := dag.Func(2, "fetch-deps", noop)
	fetchAssets := dag.Func(3, "fetch-assets", noop)
	fetchSchema := dag.Func(4, "fetch-schema", noop)
	// Stage 1
	validateCfg := dag.Func(5, "validate-config", noop)
	compileCore := dag.Func(6, "compile-core", noop)
	genTypes := dag.Func(7, "gen-types", noop)
	procAssets := dag.Func(8, "process-assets", noop)
	// Stage 2
	lint := dag.Func(9, "lint", noop)
	compPlugins := dag.Func(10, "compile-plugins", noop)
	optAssets := dag.Func(11, "optimize-assets", noop)
	// Stage 3
	testUnit := dag.Func(12, "test-unit", noop)
	testInteg := dag.Func(13, "test-integ", noop)
	bundle := dag.Func(14, "bundle", noop)
	// Stage 4
	sign := dag.Func(15, "sign", noop)
	publish := dag.Func(16, "publish", noop)
	notify := dag.Func(17, "notify", noop)

	sch := scheduler.New()
	s.mustAdd(sch, initConfig)
	s.mustAdd(sch, fetchDeps)
	s.mustAdd(sch, fetchAssets)
	s.mustAdd(sch, fetchSchema)
	s.mustAdd(sch, validateCfg, initConfig)
	s.mustAdd(sch, compileCore, initConfig, fetchDeps)
	s.mustAdd(sch, genTypes, fetchDeps, fetchSchema)
	s.mustAdd(sch, procAssets, initConfig, fetchAssets)
	s.mustAdd(sch, lint, validateCfg, compileCore)
	s.mustAdd(sch, compPlugins, fetchDeps, compileCore, genTypes) // 3 deps
	s.mustAdd(sch, optAssets, genTypes, procAssets)
	s.mustAdd(sch, testUnit, lint, compPlugins)
	s.mustAdd(sch, testInteg, genTypes, compPlugins, optAssets) // 3 deps
	s.mustAdd(sch, bundle, compileCore, compPlugins, optAssets) // 3 deps
	s.mustAdd(sch, sign, lint, testUnit, testInteg, bundle)     // 4 deps
	s.mustAdd(sch, publish, sign)
	s.mustAdd(sch, notify, testInteg, publish)

	plan, err := sch.ExecutionPlan()
	s.Require().NoError(err)
	s.Require().Len(plan, 17)

	pos := make(map[string]int, len(plan))
	for i, entry := range plan {
		pos[entry] = i
	}

	s.assertBefore(pos, initConfig, validateCfg)
	s.assertBefore(pos, initConfig, compileCore)
	s.assertBefore(pos, fetchDeps, compileCore)
	s.assertBefore(pos, fetchDeps, genTypes)
	s.assertBefore(pos, fetchSchema, genTypes)
	s.assertBefore(pos, initConfig, procAssets)
	s.assertBefore(pos, fetchAssets, procAssets)
	s.assertBefore(pos, validateCfg, lint)
	s.assertBefore(pos, compileCore, lint)
	s.assertBefore(pos, fetchDeps, compPlugins)
	s.assertBefore(pos, compileCore, compPlugins)
	s.assertBefore(pos, genTypes, compPlugins)
	s.assertBefore(pos, genTypes, optAssets)
	s.assertBefore(pos, procAssets, optAssets)
	s.assertBefore(pos, lint, testUnit)
	s.assertBefore(pos, compPlugins, testUnit)
	s.assertBefore(pos, genTypes, testInteg)
	s.assertBefore(pos, compPlugins, testInteg)
	s.assertBefore(pos, optAssets, testInteg)
	s.assertBefore(pos, compileCore, bundle)
	s.assertBefore(pos, compPlugins, bundle)
	s.assertBefore(pos, optAssets, bundle)
	s.assertBefore(pos, lint, sign)
	s.assertBefore(pos, testUnit, sign)
	s.assertBefore(pos, testInteg, sign)
	s.assertBefore(pos, bundle, sign)
	s.assertBefore(pos, sign, publish)
	s.assertBefore(pos, testInteg, notify)
	s.assertBefore(pos, publish, notify)
}

func (s *SchedulerSuite) TestExecutionPlan_Empty() {
	plan, err := scheduler.New().ExecutionPlan()
	s.Require().NoError(err)
	s.Empty(plan)
}

// ── Race / concurrency ────────────────────────────────────────────────────────

// TestRun_ConcurrentAddTask verifies that AddTask called concurrently with Run
// does not cause data races. The new tasks are added after Run has started;
// they are not executed in the current run (Run operates on a snapshot), but
// no corruption or panic must occur.
func (s *SchedulerSuite) TestRun_ConcurrentAddTask() {
	sch := scheduler.New()

	// Seed the scheduler with tasks that give Run enough time to still be in
	// flight while the goroutine below calls AddTask.
	const numTasks = 20
	prev := dag.Func(1, "root", func(_ context.Context) error { return nil })
	s.mustAdd(sch, prev)

	for i := uint64(2); i <= numTasks; i++ {
		id := i
		cur := dag.Func(id, fmt.Sprintf("t%d", id), func(_ context.Context) error {
			return nil
		})
		s.mustAdd(sch, cur, prev)
		prev = cur
	}

	runDone := make(chan error, 1)

	go func() {
		runDone <- sch.Run(context.Background())
	}()

	// Attempt to register new independent tasks while Run is executing.
	// AddTask must not corrupt the scheduler; errors (ErrTaskInProgress is not
	// returned by AddTask, so we just ignore registration errors here).
	for i := uint64(numTasks + 1); i <= numTasks+10; i++ {
		id := i
		_ = sch.AddTask(dag.Func(id, fmt.Sprintf("extra-%d", id), func(_ context.Context) error {
			return nil
		}))
	}

	s.Require().NoError(<-runDone)
}

// mustAdd is a helper that calls AddTask and fails the test on error.
func (s *SchedulerSuite) mustAdd(sch *scheduler.Scheduler, t dag.Task, deps ...dag.Task) {
	s.T().Helper()
	s.Require().NoError(sch.AddTask(t, deps...))
}

// assertBefore asserts that dep appears before task in plan (keyed by "<id>: <name>").
func (s *SchedulerSuite) assertBefore(pos map[string]int, dep, task dag.Task) {
	s.T().Helper()
	depEntry := fmt.Sprintf("%d: %s", dep.ID(), dep.Name())
	taskEntry := fmt.Sprintf("%d: %s", task.ID(), task.Name())
	di, dok := pos[depEntry]
	ti, tok := pos[taskEntry]
	s.True(dok, "entry %q missing from plan", depEntry)
	s.True(tok, "entry %q missing from plan", taskEntry)
	if dok && tok {
		s.Less(di, ti, "want %q before %q", depEntry, taskEntry)
	}
}
