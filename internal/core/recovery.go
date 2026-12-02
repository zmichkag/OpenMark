package core

import (
	"context"
	"fmt"
	"rovnoMark/internal/models"
	"time"
)

func (tp *TaskProcessor) LockEquipmentChanges() func() {
	tp.equipmentMu.Lock()
	return tp.equipmentMu.Unlock
}

// Called once at startup, before driver construction and background I/O.
func (tp *TaskProcessor) RecoverTasks() error {
	if err := tp.Store.PrepareTaskRecovery(); err != nil {
		return err
	}
	tasks, err := tp.Store.GetActiveTasks(0, 0)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		id, line := task["task_id"].(int), task["line_id"].(int)
		if _, err := tp.lineGate(line, id); err != nil {
			return err
		}
		tp.logTaskAction(id, line, "error", "восстановлено заблокированное задание после перезапуска")
	}
	return nil
}

func (pm *PrinterManager) SetFaultHandler(handler func(int, error)) {
	pm.mu.Lock()
	pm.faultHandler = handler
	pm.mu.Unlock()
}
func (pm *PrinterManager) reportPrinterFault(id int, err error) {
	pm.mu.RLock()
	handler := pm.faultHandler
	pm.mu.RUnlock()
	if handler != nil && err != nil {
		handler(id, err)
	}
}
func (tp *TaskProcessor) PrinterFault(printerID int, err error) {
	lines, e := tp.Store.GetPrinterLineMap()
	if e != nil {
		return
	}
	line, ok := lines[printerID]
	if !ok {
		return
	}
	task, e := tp.Store.GetActiveTaskByLine(line)
	if e != nil || task == 0 {
		return
	}
	c, e := tp.Store.GetTaskControl(task)
	if e != nil || (c.Status != models.TaskStateActive && c.Status != models.TaskStatePausing && c.Status != models.TaskStatePaused) || c.ResumeBlockReason != "" {
		return
	}
	tp.blockDeliveryFailure(line, task, err)
}

// Checks paused queues without opening admission or reinitializing drivers.
func (tp *TaskProcessor) MonitorPaused(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tp.CheckPausedSessions(ctx)
		}
	}
}
func (tp *TaskProcessor) CheckPausedSessions(ctx context.Context) {
	tp.pauseMu.Lock()
	saved := make(map[int]*taskPauseSnapshot, len(tp.pauseSnapshots))
	for id, s := range tp.pauseSnapshots {
		if s != nil {
			saved[id] = s
		}
	}
	tp.pauseMu.Unlock()
	for id, s := range saved {
		c, err := tp.Store.GetTaskControl(id)
		if err != nil || c.Status != models.TaskStatePaused || c.ResumeBlockReason != "" {
			continue
		}
		probe, ok := s.driver.(PauseResumePrinter)
		if !ok {
			continue
		}
		check, cancel := context.WithTimeout(ctx, 5*time.Second)
		now, err := probe.VerifyResume(check, s.checkpoint)
		cancel()
		if err == nil && (now.Session != s.checkpoint.Session || now.Template != c.Template || now.LastPrintedIndex < s.checkpoint.LastPrintedIndex) {
			err = fmt.Errorf("состояние очереди изменилось на паузе")
		}
		if err != nil {
			tp.blockDeliveryFailure(c.LineID, id, err)
		}
	}
}
