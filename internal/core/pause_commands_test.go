package core

import (
	"context"
	"errors"
	"rovnoMark/internal/models"
	"testing"
	"time"
)

type checkpointPrinter struct {
	blockingFeedPrinter
	checkpoint         ResumeCheckpoint
	verified           chan struct{}
	releaseVerify      chan struct{}
	ignoreCancellation bool
}

func (p *checkpointPrinter) PauseCheckpoint(context.Context) (ResumeCheckpoint, error) {
	return p.checkpoint, nil
}
func (p *checkpointPrinter) VerifyResume(ctx context.Context, _ ResumeCheckpoint) (ResumeCheckpoint, error) {
	if p.verified != nil {
		close(p.verified)
		if p.ignoreCancellation {
			<-p.releaseVerify
			return p.checkpoint, nil
		}
		select {
		case <-p.releaseVerify:
		case <-ctx.Done():
			return ResumeCheckpoint{}, ctx.Err()
		}
	}
	return p.checkpoint, nil
}

func TestStopOutranksLateResumeResponse(t *testing.T) {
	tp, line, task, p := checkpointProcessor(t)
	if _, err := tp.PauseTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	p.verified = make(chan struct{})
	p.releaseVerify = make(chan struct{})
	p.ignoreCancellation = true
	done := make(chan error, 1)
	go func() { _, err := tp.ResumeTask(context.Background(), task); done <- err }()
	select {
	case <-p.verified:
	case <-time.After(time.Second):
		t.Fatal("probe not started")
	}
	if err := tp.RequestTaskStop(line, task); err != nil {
		t.Fatal(err)
	}
	close(p.releaseVerify)
	if err := <-done; !errors.Is(err, ErrStopPriority) {
		t.Fatalf("late resume=%v", err)
	}
	c, _ := tp.Store.GetTaskControl(task)
	if c.Status != models.TaskStateStopping {
		t.Fatalf("revived: %s", c.Status)
	}
}

func TestPauseCancellationKeepsPausingAndCanBeRetried(t *testing.T) {
	tp, line, task, _ := checkpointProcessor(t)
	release, err := tp.beginLineFeed(line, task)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := tp.PauseTask(ctx, task); done <- err }()
	deadline := time.Now().Add(time.Second)
	for {
		c, _ := tp.Store.GetTaskControl(task)
		if c.Status == models.TaskStatePausing {
			break
		}
		if time.Now().After(deadline) {
			release()
			t.Fatal("pause did not start")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		release()
		t.Fatalf("pause=%v", err)
	}
	c, _ := tp.Store.GetTaskControl(task)
	if c.Status != models.TaskStatePausing {
		release()
		t.Fatalf("false pause completion: %s", c.Status)
	}
	release()
	r, err := tp.PauseTask(context.Background(), task)
	if err != nil || r.Status != models.TaskStatePaused {
		t.Fatalf("retry=%+v %v", r, err)
	}
}

func checkpointProcessor(t *testing.T) (*TaskProcessor, int, int, *checkpointPrinter) {
	t.Helper()
	p := &checkpointPrinter{checkpoint: ResumeCheckpoint{Session: "session-1", Template: "label"}}
	tp, line, task, _ := feedTestProcessor(t, p)
	return tp, line, task, p
}

func TestPauseResumeCommandsAreIdempotentAndPreserveTask(t *testing.T) {
	tp, line, task, _ := checkpointProcessor(t)
	for i := 0; i < 2; i++ {
		r, err := tp.PauseTask(context.Background(), task)
		if err != nil || r.Status != models.TaskStatePaused || !r.CanResume {
			t.Fatalf("pause=%+v err=%v", r, err)
		}
	}
	if err := tp.withLineFeed(line, task, func() error { t.Fatal("sent on pause"); return nil }); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("send=%v", err)
	}
	for i := 0; i < 2; i++ {
		r, err := tp.ResumeTask(context.Background(), task)
		if err != nil || r.Status != models.TaskStateActive {
			t.Fatalf("resume=%+v err=%v", r, err)
		}
	}
	if err := tp.withLineFeed(line, task, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	codes, err := tp.Store.GetPendingCodes(task, 10)
	if err != nil || len(codes) != 2 {
		t.Fatalf("codes changed: %v %v", codes, err)
	}
}

func TestStopCancelsResumeAndPreventsReactivation(t *testing.T) {
	tp, line, task, p := checkpointProcessor(t)
	if _, err := tp.PauseTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	p.verified = make(chan struct{})
	p.releaseVerify = make(chan struct{})
	done := make(chan error, 1)
	go func() { _, err := tp.ResumeTask(context.Background(), task); done <- err }()
	select {
	case <-p.verified:
	case <-time.After(time.Second):
		t.Fatal("resume probe did not start")
	}
	if err := tp.RequestTaskStop(line, task); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrStopPriority) {
			t.Fatalf("resume=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("STOP did not cancel resume")
	}
	c, err := tp.Store.GetTaskControl(task)
	if err != nil || c.Status != models.TaskStateStopping {
		t.Fatalf("control=%+v err=%v", c, err)
	}
	if _, err := tp.ResumeTask(context.Background(), task); !errors.Is(err, ErrStopPriority) {
		t.Fatalf("revived after STOP: %v", err)
	}
	if err := tp.OpenLineFeed(line, task); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("opened after STOP: %v", err)
	}
	if _, err := tp.Store.CreateTask(line, "other", "", "{}", ""); err == nil {
		t.Fatal("new task admitted before stop cleanup")
	}
}

func TestStopCancelsPauseDrain(t *testing.T) {
	tp, line, task, _ := checkpointProcessor(t)
	release, err := tp.beginLineFeed(line, task)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	done := make(chan error, 1)
	go func() { _, err := tp.PauseTask(context.Background(), task); done <- err }()
	deadline := time.Now().Add(time.Second)
	for {
		c, err := tp.Store.GetTaskControl(task)
		if err != nil {
			t.Fatal(err)
		}
		if c.Status == models.TaskStatePausing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pause did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if err := tp.RequestTaskStop(line, task); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("pause succeeded after STOP")
		}
	case <-time.After(time.Second):
		t.Fatal("pause drain not canceled")
	}
	c, _ := tp.Store.GetTaskControl(task)
	if c.Status != models.TaskStateStopping {
		t.Fatalf("status=%s", c.Status)
	}
}

func TestResumeRejectsChangedSessionAndMissingCheckpoint(t *testing.T) {
	for _, kind := range []string{"session-changed", "restart"} {
		t.Run(kind, func(t *testing.T) {
			tp, _, task, p := checkpointProcessor(t)
			if _, err := tp.PauseTask(context.Background(), task); err != nil {
				t.Fatal(err)
			}
			if kind == "session-changed" {
				p.checkpoint.Session = "session-2"
			} else {
				tp = &TaskProcessor{Store: tp.Store, Manager: tp.Manager}
			}
			r, err := tp.ResumeTask(context.Background(), task)
			if !errors.Is(err, ErrResumeUnsafe) || r.Status != models.TaskStatePaused || r.ResumeBlockReason == "" {
				t.Fatalf("resume=%+v err=%v", r, err)
			}
		})
	}
}
