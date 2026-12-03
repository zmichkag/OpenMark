package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
)

var (
	ErrPauseDisabled = errors.New("пауза и продолжение выключены для линии")
	ErrResumeUnsafe  = errors.New("безопасное продолжение не подтверждено")
)

// Drivers must supply fresh, non-destructive evidence, not merely GetStatus.
// Drivers without sufficient evidence must explicitly reject continuation.
type PauseResumePrinter interface {
	PauseCheckpoint(context.Context) (ResumeCheckpoint, error)
	VerifyResume(context.Context, ResumeCheckpoint) (ResumeCheckpoint, error)
}
type ResumeCheckpoint = models.ResumeCheckpoint
type taskPauseSnapshot struct {
	printerID     int
	driver        Printer
	configuration string
	checkpoint    ResumeCheckpoint
}
type TaskActionResult struct {
	TaskID            int              `json:"task_id"`
	LineID            int              `json:"line_id"`
	Status            models.TaskState `json:"status"`
	CanResume         bool             `json:"can_resume"`
	ResumeBlockReason string           `json:"resume_block_reason,omitempty"`
	Message           string           `json:"message,omitempty"`
}

// TaskPauseControls is a read-only projection for polling the operator UI.
// ResumeTask still performs fresh hardware checks before opening the feed.
type TaskPauseControls struct {
	CanPause  bool
	CanResume bool
	Busy      bool
	Reason    string
}

func (tp *TaskProcessor) TaskPauseControls(taskID int) (TaskPauseControls, error) {
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil {
		return TaskPauseControls{}, err
	}
	m := tp.commandLine(c.LineID)
	m.mu.Lock()
	busy := len(m.serial) != 0 || m.stopTaskID == taskID
	m.mu.Unlock()
	result := TaskPauseControls{Busy: busy, Reason: c.ResumeBlockReason}
	if !c.PauseResumeEnabled || busy || c.ResumeBlockReason != "" {
		return result, nil
	}
	result.CanPause = c.Status == models.TaskStateActive
	if c.Status == models.TaskStatePaused {
		tp.pauseMu.Lock()
		saved := tp.pauseSnapshots[taskID]
		tp.pauseMu.Unlock()
		result.CanResume = saved != nil
		if saved == nil {
			result.Reason = "Продолжение невозможно: нет подтверждённой сессии паузы; состояние очереди неизвестно"
		}
	}
	return result, nil
}

func actionResult(taskID int, c storage.TaskControl) TaskActionResult {
	return TaskActionResult{TaskID: taskID, LineID: c.LineID, Status: c.Status, ResumeBlockReason: c.ResumeBlockReason}
}
func (tp *TaskProcessor) logTaskAction(taskID, lineID int, event, message string) {
	_ = tp.Store.SaveEventLog(&lineID, nil, event, fmt.Sprintf("Задание #%d: %s", taskID, message))
}
func configSignature(cfg models.PrinterConfig) string { b, _ := json.Marshal(cfg); return string(b) }

func (tp *TaskProcessor) PauseTask(ctx context.Context, taskID int) (TaskActionResult, error) {
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil {
		return TaskActionResult{}, err
	}
	cmd, err := tp.AcquireTaskCommand(ctx, c.LineID, taskID, false)
	if err != nil {
		return actionResult(taskID, c), err
	}
	defer cmd.Finish()
	c, err = tp.Store.GetTaskControl(taskID)
	if err != nil {
		return TaskActionResult{}, err
	}
	if !c.PauseResumeEnabled {
		return actionResult(taskID, c), ErrPauseDisabled
	}
	if err := cmd.Check(); err != nil {
		return actionResult(taskID, c), err
	}
	if c.Status == models.TaskStatePaused {
		result := actionResult(taskID, c)
		tp.pauseMu.Lock()
		saved := tp.pauseSnapshots[taskID]
		tp.pauseMu.Unlock()
		result.CanResume = saved != nil && c.ResumeBlockReason == ""
		return result, nil
	}
	if c.Status != models.TaskStateActive && c.Status != models.TaskStatePausing {
		return actionResult(taskID, c), storage.ErrTaskStateConflict
	}
	tp.logTaskAction(taskID, c.LineID, "info", "запрошена пауза")
	// Close admission before changing the status, then await the same drain.
	g, err := tp.lineGate(c.LineID, taskID)
	if err != nil {
		return actionResult(taskID, c), err
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	if c.Status == models.TaskStateActive {
		err = cmd.Commit(func() error {
			return tp.Store.TransitionTaskStatus(taskID, models.TaskStateActive, models.TaskStatePausing)
		})
		if err != nil {
			return actionResult(taskID, c), err
		}
	}
	if err := tp.BlockLineFeed(cmd.Context, c.LineID, taskID); err != nil {
		if priority := cmd.Check(); priority != nil {
			err = priority
		}
		tp.logTaskAction(taskID, c.LineID, "error", "пауза не завершена: "+err.Error())
		return actionResult(taskID, c), err
	}
	if err := cmd.Check(); err != nil {
		return actionResult(taskID, c), err
	}
	c, err = tp.Store.GetTaskControl(taskID)
	if err != nil {
		return TaskActionResult{}, err
	}
	var saved *taskPauseSnapshot
	reason := c.ResumeBlockReason
	if reason == "" {
		saved, reason = tp.capturePause(cmd.Context, taskID, c)
	}
	err = cmd.Commit(func() error {
		fresh, err := tp.Store.GetTaskControl(taskID)
		if err != nil {
			return err
		}
		if fresh.ResumeBlockReason != "" {
			reason = fresh.ResumeBlockReason
			saved = nil
		}
		if reason != "" {
			if err := tp.Store.SetResumeBlockReason(taskID, reason); err != nil {
				return err
			}
		}
		if err := tp.Store.TransitionTaskStatus(taskID, models.TaskStatePausing, models.TaskStatePaused); err != nil {
			return err
		}
		tp.pauseMu.Lock()
		if tp.pauseSnapshots == nil {
			tp.pauseSnapshots = make(map[int]*taskPauseSnapshot)
		}
		tp.pauseSnapshots[taskID] = saved
		tp.pauseMu.Unlock()
		return nil
	})
	if err != nil {
		return actionResult(taskID, c), err
	}
	c.Status = models.TaskStatePaused
	c.ResumeBlockReason = reason
	result := actionResult(taskID, c)
	result.CanResume = saved != nil && reason == ""
	result.Message = "Уже переданные принтеру этикетки ещё могут выйти"
	tp.logTaskAction(taskID, c.LineID, "info", "пауза завершена"+reasonSuffix(reason))
	return result, nil
}
func reasonSuffix(reason string) string {
	if reason == "" {
		return ""
	}
	return "; " + reason
}

func (tp *TaskProcessor) capturePause(ctx context.Context, taskID int, c storage.TaskControl) (*taskPauseSnapshot, string) {
	printers, err := tp.Store.GetPrintersByLine(c.LineID)
	if err != nil {
		return nil, "Не удалось проверить состав линии: " + err.Error()
	}
	if len(printers) != 1 {
		return nil, "Продолжение разрешено только для проверенной линии с одним принтером"
	}
	cfg := printers[0]
	exclusive, err := tp.Store.PrinterExclusiveToLine(cfg.ID, c.LineID)
	if err != nil || !exclusive {
		return nil, "Продолжение невозможно: принтер не закреплён исключительно за этой линией"
	}
	driver := tp.Manager.GetPrinter(cfg.ID)
	probe, ok := driver.(PauseResumePrinter)
	if !ok {
		return nil, "Продолжение невозможно: драйвер не подтверждает сохранность очереди принтера"
	}
	cp, err := probe.PauseCheckpoint(ctx)
	if err != nil {
		return nil, "Не удалось подтвердить состояние очереди: " + err.Error()
	}
	max, unknown, err := tp.Store.DeliveryBounds(taskID, cfg.ID)
	if err != nil {
		return nil, err.Error()
	}
	if cp.Session == "" || cp.Template != c.Template || cp.LastPrintedIndex < 0 || cp.LastPrintedIndex > max || unknown != 0 {
		return nil, "Продолжение невозможно: состояние очереди принтера неизвестно"
	}
	return &taskPauseSnapshot{printerID: cfg.ID, driver: driver, configuration: configSignature(cfg), checkpoint: cp}, ""
}

func (tp *TaskProcessor) ResumeTask(ctx context.Context, taskID int) (TaskActionResult, error) {
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil {
		return TaskActionResult{}, err
	}
	cmd, err := tp.AcquireTaskCommand(ctx, c.LineID, taskID, false)
	if err != nil {
		return actionResult(taskID, c), err
	}
	defer cmd.Finish()
	c, err = tp.Store.GetTaskControl(taskID)
	if err != nil {
		return TaskActionResult{}, err
	}
	if !c.PauseResumeEnabled {
		return actionResult(taskID, c), ErrPauseDisabled
	}
	if err := cmd.Check(); err != nil {
		return actionResult(taskID, c), err
	}
	if c.Status == models.TaskStateActive && c.ResumeBlockReason == "" {
		return actionResult(taskID, c), nil
	}
	if c.Status != models.TaskStatePaused {
		return actionResult(taskID, c), storage.ErrTaskStateConflict
	}
	tp.logTaskAction(taskID, c.LineID, "info", "запрошено продолжение")
	unsafe := func(reason string) (TaskActionResult, error) {
		if err := cmd.Commit(func() error { return tp.Store.SetResumeBlockReason(taskID, reason) }); err != nil {
			return actionResult(taskID, c), err
		}
		c.ResumeBlockReason = reason
		tp.logTaskAction(taskID, c.LineID, "error", reason)
		return actionResult(taskID, c), fmt.Errorf("%w: %s", ErrResumeUnsafe, reason)
	}
	if c.ResumeBlockReason != "" {
		return unsafe(c.ResumeBlockReason)
	}
	tp.pauseMu.Lock()
	saved := tp.pauseSnapshots[taskID]
	tp.pauseMu.Unlock()
	if saved == nil {
		return unsafe("Продолжение невозможно: нет подтверждённой сессии паузы; состояние очереди неизвестно")
	}
	printers, err := tp.Store.GetPrintersByLine(c.LineID)
	if err != nil {
		return actionResult(taskID, c), err
	}
	if len(printers) != 1 || printers[0].ID != saved.printerID || configSignature(printers[0]) != saved.configuration {
		return unsafe("Продолжение невозможно: состав или настройки принтеров линии изменились")
	}
	driver := tp.Manager.GetPrinter(saved.printerID)
	exclusive, err := tp.Store.PrinterExclusiveToLine(saved.printerID, c.LineID)
	if err != nil || !exclusive {
		return unsafe("Продолжение невозможно: принтер используется несколькими линиями")
	}
	if driver == nil || reflect.TypeOf(driver) != reflect.TypeOf(saved.driver) || !reflect.TypeOf(driver).Comparable() || driver != saved.driver {
		return unsafe("Продолжение невозможно: экземпляр драйвера изменился")
	}
	probe, ok := driver.(PauseResumePrinter)
	if !ok {
		return unsafe("Драйвер не поддерживает проверку продолжения")
	}
	now, err := probe.VerifyResume(cmd.Context, saved.checkpoint)
	if err := cmd.Check(); err != nil {
		return actionResult(taskID, c), err
	}
	if err != nil {
		return unsafe("Продолжение невозможно: " + err.Error())
	}
	max, unknown, err := tp.Store.DeliveryBounds(taskID, saved.printerID)
	if err != nil {
		return unsafe(err.Error())
	}
	if now.Session != saved.checkpoint.Session || now.Template != c.Template || now.LastPrintedIndex < saved.checkpoint.LastPrintedIndex || now.LastPrintedIndex > max || unknown != 0 {
		return unsafe("Продолжение невозможно: состояние очереди принтера неизвестно")
	}
	tp.activeMu.Lock()
	running := tp.activeTasks[taskID] > 0
	tp.activeMu.Unlock()
	if max > 0 && !running {
		return unsafe("Продолжение невозможно: исходный цикл подачи завершён")
	}
	if _, err := tp.Store.MarkAsPrinted(taskID, saved.printerID, now.LastPrintedIndex); err != nil {
		return unsafe(err.Error())
	}
	err = cmd.Commit(func() error {
		fresh, err := tp.Store.GetTaskControl(taskID)
		if err != nil {
			return err
		}
		if fresh.ResumeBlockReason != "" {
			return ErrResumeUnsafe
		}
		if err := tp.Store.TransitionTaskStatus(taskID, models.TaskStatePaused, models.TaskStateActive); err != nil {
			return err
		}
		if err := tp.OpenLineFeed(c.LineID, taskID); err != nil {
			_ = tp.Store.TransitionTaskStatus(taskID, models.TaskStateActive, models.TaskStatePaused)
			return err
		}
		tp.pauseMu.Lock()
		delete(tp.pauseSnapshots, taskID)
		tp.pauseMu.Unlock()
		return nil
	})
	if err != nil {
		return actionResult(taskID, c), err
	}
	c.Status = models.TaskStateActive
	tp.logTaskAction(taskID, c.LineID, "info", "продолжена та же партия")
	return actionResult(taskID, c), nil
}
