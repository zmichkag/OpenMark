package core

import (
	"context"
	"errors"
	"rovnoMark/internal/models"
	"testing"
)

func TestRecoveryKeepsAllUnfinishedTasksBlocked(t *testing.T) {
	for _, state := range []models.TaskState{models.TaskStateInitializing, models.TaskStateActive, models.TaskStatePausing, models.TaskStatePaused, models.TaskStateStopping} {
		t.Run(string(state), func(t *testing.T) {
			tp, line, task, _ := checkpointProcessor(t)
			if err := tp.Store.SetTaskStatus(task, state); err != nil {
				t.Fatal(err)
			}
			restarted := &TaskProcessor{Store: tp.Store, Manager: tp.Manager}
			if err := restarted.RecoverTasks(); err != nil {
				t.Fatal(err)
			}
			if err := restarted.RecoverTasks(); err != nil {
				t.Fatal(err)
			}
			c, err := tp.Store.GetTaskControl(task)
			if err != nil {
				t.Fatal(err)
			}
			want := models.TaskStatePaused
			if state == models.TaskStateStopping {
				want = state
			}
			if c.Status != want || c.ResumeBlockReason == "" {
				t.Fatalf("control=%+v", c)
			}
			if restarted.IsPumping(task) {
				t.Fatal("recovery started a worker")
			}
			if err := restarted.withLineFeed(line, task, func() error { t.Fatal("recovered feed opened"); return nil }); !errors.Is(err, ErrLineFeedBlocked) {
				t.Fatalf("send=%v", err)
			}
			if _, err := restarted.ResumeTask(context.Background(), task); err == nil {
				t.Fatal("recovered job resumed")
			}
			if _, err := tp.Store.CreateTask(line, "other", "", "{}", ""); err == nil {
				t.Fatal("line freed by recovery")
			}
		})
	}
}
func TestPausedMonitorLatchesSessionLoss(t *testing.T) {
	tp, _, task, p := checkpointProcessor(t)
	if _, err := tp.PauseTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	p.checkpoint.Session = "rebooted"
	tp.CheckPausedSessions(context.Background())
	c, _ := tp.Store.GetTaskControl(task)
	if c.ResumeBlockReason == "" {
		t.Fatal("session loss not recorded")
	}
	p.checkpoint.Session = "session-1"
	if _, err := tp.ResumeTask(context.Background(), task); !errors.Is(err, ErrResumeUnsafe) {
		t.Fatalf("automatic recovery cleared uncertainty: %v", err)
	}
}
