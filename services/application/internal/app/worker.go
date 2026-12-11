package app

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"
)

// Worker drives the submit sagas with `loops` concurrent loops. Each loop
// runs ProcessDue until nothing is due, then waits for the poll interval or
// a Wake. Loops never claim the same saga (Claim uses FOR UPDATE SKIP LOCKED
// plus a lease). Crash recovery needs nothing extra: a saga abandoned
// mid-step keeps a past next_run_at once its lease ends and is claimed again
// (ADR 0011).
type Worker struct {
	svc   *Service
	poll  time.Duration
	wakes []chan struct{} // one buffered(1) channel per loop
	log   *slog.Logger
}

// NewWorker returns a worker with loops (at least 1) concurrent loops
// polling every poll; log may be nil.
func NewWorker(svc *Service, poll time.Duration, loops int, log *slog.Logger) *Worker {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	loops = max(loops, 1)
	wakes := make([]chan struct{}, loops)
	for i := range wakes {
		wakes[i] = make(chan struct{}, 1)
	}
	return &Worker{svc: svc, poll: poll, wakes: wakes, log: log}
}

// Wake asks every loop to look for due sagas now; it never blocks.
func (w *Worker) Wake() {
	for _, c := range w.wakes {
		select {
		case c <- struct{}{}:
		default:
		}
	}
}

// Run starts the loops and returns nil once ctx is cancelled and every loop
// has stopped.
func (w *Worker) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, c := range w.wakes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx, c)
		}()
	}
	wg.Wait()
	return nil
}

func (w *Worker) loop(ctx context.Context, wake <-chan struct{}) {
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		for ctx.Err() == nil {
			n, err := w.svc.ProcessDue(ctx)
			if err != nil {
				if ctx.Err() == nil {
					w.log.Error("saga claim failed", "err", err)
				}
				break
			}
			if n == 0 {
				break
			}
		}
		t.Reset(w.poll)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-wake:
		}
	}
}
