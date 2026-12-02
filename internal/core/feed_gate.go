package core

import (
	"context"
	"errors"
	"sync"
)

var ErrLineFeedBlocked = errors.New("подача на линии заблокирована")

// feedGate closes admission immediately; already admitted operations retain
// their permits until all selection, delivery and bookkeeping have finished.
type feedGate struct {
	mu       sync.Mutex
	taskID   int
	closed   bool
	inFlight int
	drained  chan struct{}
}

func newFeedGate(taskID int, closed bool) *feedGate {
	drained := make(chan struct{})
	close(drained)
	return &feedGate{taskID: taskID, closed: closed, drained: drained}
}

func (g *feedGate) acquire(taskID int) (func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.taskID != taskID || g.closed {
		return nil, ErrLineFeedBlocked
	}
	if g.inFlight == 0 {
		g.drained = make(chan struct{})
	}
	g.inFlight++
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.inFlight--
			if g.inFlight == 0 {
				close(g.drained)
			}
		})
	}, nil
}

func (g *feedGate) closeAndWait(ctx context.Context, taskID int) error {
	g.mu.Lock()
	if taskID != g.taskID {
		g.mu.Unlock()
		return ErrLineFeedBlocked
	}
	g.closed = true
	drained := g.drained
	g.mu.Unlock()
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *feedGate) open(taskID int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if taskID != g.taskID || g.inFlight != 0 {
		return ErrLineFeedBlocked
	}
	g.closed = false
	return nil
}
