package core

import (
	"context"
	"errors"
	"rovnoMark/internal/models"
	"sync"
	"time"
)

var ErrStopPriority = errors.New("задание останавливается: СТОП имеет приоритет")

type lineCommands struct {
	mu           sync.Mutex
	serial       chan struct{}
	stopTaskID   int
	activeTaskID int
	cancel       context.CancelFunc
}

type TaskCommand struct {
	Context          context.Context
	owner            *lineCommands
	taskID           int
	stop             bool
	cancel           context.CancelFunc
	releaseEquipment func()
}

func (tp *TaskProcessor) commandLine(lineID int) *lineCommands {
	tp.commandMu.Lock()
	defer tp.commandMu.Unlock()
	if tp.commands == nil {
		tp.commands = make(map[int]*lineCommands)
	}
	if tp.commands[lineID] == nil {
		tp.commands[lineID] = &lineCommands{serial: make(chan struct{}, 1)}
	}
	return tp.commands[lineID]
}

func (tp *TaskProcessor) AcquireTaskCommand(ctx context.Context, lineID, taskID int, stop bool) (*TaskCommand, error) {
	for !tp.equipmentMu.TryRLock() {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	m := tp.commandLine(lineID)
	select {
	case m.serial <- struct{}{}:
	case <-ctx.Done():
		tp.equipmentMu.RUnlock()
		return nil, ctx.Err()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !stop && taskID != 0 && m.stopTaskID == taskID {
		<-m.serial
		tp.equipmentMu.RUnlock()
		return nil, ErrStopPriority
	}
	ctx, cancel := context.WithCancel(ctx)
	c := &TaskCommand{Context: ctx, owner: m, taskID: taskID, stop: stop, cancel: cancel, releaseEquipment: tp.equipmentMu.RUnlock}
	m.activeTaskID = taskID
	if !stop {
		m.cancel = cancel
	}
	return c, nil
}

func (c *TaskCommand) BindTask(taskID int) {
	c.owner.mu.Lock()
	defer c.owner.mu.Unlock()
	c.taskID = taskID
	c.owner.activeTaskID = taskID
}

func (c *TaskCommand) Finish() {
	c.owner.mu.Lock()
	c.cancel()
	c.owner.cancel = nil
	c.owner.activeTaskID = 0
	c.owner.mu.Unlock()
	<-c.owner.serial
	c.releaseEquipment()
}

func (c *TaskCommand) checkLocked() error {
	if !c.stop && c.taskID != 0 && c.owner.stopTaskID == c.taskID {
		return ErrStopPriority
	}
	return c.Context.Err()
}

func (c *TaskCommand) Check() error {
	c.owner.mu.Lock()
	defer c.owner.mu.Unlock()
	return c.checkLocked()
}

// Only short DB/state operations belong here. STOP can cancel probes and
// drain waits without waiting for this command's serial token.
func (c *TaskCommand) Commit(fn func() error) error {
	c.owner.mu.Lock()
	defer c.owner.mu.Unlock()
	if err := c.checkLocked(); err != nil {
		return err
	}
	return fn()
}

// STOP closes admission and persists intent before waiting for a running
// pause/resume/append. "stopping" keeps the line occupied during cleanup.
func (tp *TaskProcessor) RequestTaskStop(lineID, taskID int) error {
	m := tp.commandLine(lineID)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopTaskID = taskID
	if m.activeTaskID == taskID && m.cancel != nil {
		m.cancel()
	}
	tp.feedMu.Lock()
	if g := tp.feedGates[lineID]; g != nil && g.taskID == taskID {
		g.mu.Lock()
		g.closed = true
		g.mu.Unlock()
	}
	tp.feedMu.Unlock()
	if err := tp.Store.BeginTaskStop(taskID, lineID); err != nil {
		return err
	}
	tp.pauseMu.Lock()
	delete(tp.pauseSnapshots, taskID)
	tp.pauseMu.Unlock()
	return nil
}

func taskTerminal(status string) bool {
	return status == string(models.TaskStateStopped) || status == string(models.TaskStateStopping) || status == string(models.TaskStateCompleted) || status == string(models.TaskStateFailed)
}
