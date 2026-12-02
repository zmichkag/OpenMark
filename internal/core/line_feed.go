package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"rovnoMark/internal/models"
)

var errNoPendingCodes = errors.New("нет неотправленных кодов")

func (tp *TaskProcessor) lineGate(lineID, taskID int) (*feedGate, error) {
	tp.feedMu.Lock()
	defer tp.feedMu.Unlock()
	if tp.feedGates == nil {
		tp.feedGates = make(map[int]*feedGate)
	}
	if g := tp.feedGates[lineID]; g != nil {
		if g.taskID == taskID {
			return g, nil
		}
		g.mu.Lock()
		busy := g.inFlight != 0
		g.mu.Unlock()
		if busy {
			return nil, ErrLineFeedBlocked
		}
	}
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil {
		return nil, err
	}
	activeID, err := tp.Store.GetActiveTaskByLine(lineID)
	if err != nil {
		return nil, err
	}
	if c.LineID != lineID || activeID != taskID {
		return nil, ErrLineFeedBlocked
	}
	g := newFeedGate(taskID, c.Status != models.TaskStateActive || c.ResumeBlockReason != "")
	tp.feedGates[lineID] = g
	return g, nil
}

func (tp *TaskProcessor) beginLineFeed(lineID, taskID int) (func(), error) {
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil {
		return nil, err
	}
	if c.LineID != lineID || c.Status != models.TaskStateActive || c.ResumeBlockReason != "" {
		return nil, ErrLineFeedBlocked
	}
	g, err := tp.lineGate(lineID, taskID)
	if err != nil {
		return nil, err
	}
	release, err := g.acquire(taskID)
	if err != nil {
		return nil, err
	}
	c, err = tp.Store.GetTaskControl(taskID)
	if err != nil {
		release()
		return nil, err
	}
	if c.LineID != lineID || c.Status != models.TaskStateActive || c.ResumeBlockReason != "" {
		release()
		return nil, ErrLineFeedBlocked
	}
	return release, nil
}

func (tp *TaskProcessor) withLineFeed(lineID, taskID int, send func() error) error {
	release, err := tp.beginLineFeed(lineID, taskID)
	if err != nil {
		return err
	}
	defer release()
	err = send()
	tp.blockDeliveryFailure(lineID, taskID, err)
	return err
}

// BlockLineFeed never clears printer queues. A timeout leaves the gate closed
// and must not be reported by the caller as a completed pause.
func (tp *TaskProcessor) BlockLineFeed(ctx context.Context, lineID, taskID int) error {
	g, err := tp.lineGate(lineID, taskID)
	if err != nil {
		return err
	}
	return g.closeAndWait(ctx, taskID)
}

// The command layer must first validate printer continuity and change status
// using a conditional transition. Merely reconnecting must not call this method.
func (tp *TaskProcessor) OpenLineFeed(lineID, taskID int) error {
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil {
		return err
	}
	if c.LineID != lineID || c.Status != models.TaskStateActive || c.ResumeBlockReason != "" {
		return ErrLineFeedBlocked
	}
	g, err := tp.lineGate(lineID, taskID)
	if err != nil {
		return err
	}
	return g.open(taskID)
}

func (tp *TaskProcessor) blockDeliveryFailure(lineID, taskID int, err error) {
	if err == nil || errors.Is(err, ErrLineFeedBlocked) || errors.Is(err, errNoPendingCodes) {
		return
	}
	// Close admission without waiting on the very permit owned by this sender.
	g, gateErr := tp.lineGate(lineID, taskID)
	if gateErr == nil {
		g.mu.Lock()
		g.closed = true
		g.mu.Unlock()
	}
	reason := fmt.Sprintf("Продолжение невозможно: результат отправки или состояние очереди неизвестны: %v", err)
	if saveErr := tp.Store.SetResumeBlockReason(taskID, reason); saveErr != nil {
		// In-memory admission remains closed even if durable recording fails.
		slog.Error("Не удалось сохранить блокировку задания", "task_id", taskID, "err", saveErr)
	}
}
