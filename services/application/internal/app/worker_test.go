package app_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nuroqzavitex/smarthire/services/application/internal/app"
	"github.com/nuroqzavitex/smarthire/services/application/internal/domain"
)

func TestWorker_WakeTriggersImmediateRun(t *testing.T) {
	e := newEnv(t)
	_, a := e.submit(t) // due now; the worker has not started yet
	claims := make(chan struct{}, 100)
	e.sagas.onClaim = func() { claims <- struct{}{} }

	w := app.NewWorker(e.svc, time.Hour, 1, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// Without waiting for the poll the worker drains everything due: the
	// reserve claim, the score claim, then an empty claim.
	for range 3 {
		select {
		case <-claims:
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not drain the due saga")
		}
	}
	cancel()
	require.NoError(t, <-done)
	assert.Equal(t, domain.StatusScreened, e.apps.m[a.ID].Status)
}

func TestWorker_WakeInterruptsPoll(t *testing.T) {
	e := newEnv(t)
	claims := make(chan struct{}, 100)
	e.sagas.onClaim = func() { claims <- struct{}{} }
	reserved := make(chan struct{}, 1)
	e.quota.onReserve = func() { reserved <- struct{}{} }
	w := app.NewWorker(e.svc, time.Hour, 1, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	<-claims // the first, empty loop ran; the worker now waits up to an hour

	e.submit(t) // the env's Wake hook only counts, so wake the worker by hand
	w.Wake()
	select {
	case <-reserved:
	case <-time.After(5 * time.Second):
		t.Fatal("wake did not interrupt the poll")
	}
	cancel()
	require.NoError(t, <-done)
	w.Wake() // never blocks, even with nobody listening
	w.Wake()
}

// stubSagas is a thread-safe SagaRepo whose Claim runs hook; the worker
// concurrency tests use it so they need no shared fake stores.
type stubSagas struct {
	app.SagaRepo
	hook func(ctx context.Context) ([]domain.Saga, error)
}

func (s *stubSagas) Claim(ctx context.Context, _ time.Time, _ time.Duration, _ int) ([]domain.Saga, error) {
	return s.hook(ctx)
}

func stubService(h func(ctx context.Context) ([]domain.Saga, error)) *app.Service {
	return app.NewService(app.Deps{Sagas: &stubSagas{hook: h}})
}

func TestWorker_RunsLoopsConcurrently(t *testing.T) {
	const loops = 4
	var inFlight atomic.Int32
	reached := make(chan struct{})
	var once sync.Once
	svc := stubService(func(_ context.Context) ([]domain.Saga, error) {
		if inFlight.Add(1) == loops {
			once.Do(func() { close(reached) })
		}
		select {
		case <-reached:
		case <-time.After(5 * time.Second):
		}
		return nil, nil
	})
	w := app.NewWorker(svc, time.Hour, loops, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatalf("only %d loops in flight, want %d", inFlight.Load(), loops)
	}
	cancel()
	require.NoError(t, <-done)
}

func TestWorker_WakeWakesEveryLoop(t *testing.T) {
	const loops = 4
	calls := make(chan struct{}, 100)
	svc := stubService(func(context.Context) ([]domain.Saga, error) {
		calls <- struct{}{}
		return nil, nil
	})
	w := app.NewWorker(svc, time.Hour, loops, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	wait := func(n int) {
		for range n {
			select {
			case <-calls:
			case <-time.After(5 * time.Second):
				t.Fatal("not every loop ran")
			}
		}
	}
	wait(loops) // initial drain of every loop; now all wait for an hour
	w.Wake()
	wait(loops)
	cancel()
	require.NoError(t, <-done)
}

func TestWorker_RunReturnsAfterAllLoopsStop(t *testing.T) {
	const loops = 4
	var started, finished atomic.Int32
	allStarted := make(chan struct{})
	svc := stubService(func(ctx context.Context) ([]domain.Saga, error) {
		if started.Add(1) == loops {
			close(allStarted)
		}
		<-ctx.Done()
		time.Sleep(100 * time.Millisecond) // a step finishing after cancel
		finished.Add(1)
		return nil, ctx.Err()
	})
	w := app.NewWorker(svc, time.Hour, loops, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	<-allStarted
	cancel()
	require.NoError(t, <-done)
	assert.Equal(t, int32(loops), finished.Load(), "Run returned before every loop had stopped")
}
