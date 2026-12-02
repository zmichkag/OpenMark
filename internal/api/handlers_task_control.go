package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strconv"
	"time"
)

func (s *Server) taskControlError(w http.ResponseWriter, taskID int, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, sql.ErrNoRows):
		code = http.StatusNotFound
	case errors.Is(err, core.ErrPauseDisabled):
		code = http.StatusForbidden
	case errors.Is(err, context.DeadlineExceeded):
		code = http.StatusGatewayTimeout
	case errors.Is(err, core.ErrStopPriority), errors.Is(err, core.ErrResumeUnsafe), errors.Is(err, storage.ErrTaskStateConflict), errors.Is(err, core.ErrLineFeedBlocked), errors.Is(err, context.Canceled):
		code = http.StatusConflict
	}
	response := map[string]any{"error": err.Error(), "task_id": taskID, "can_resume": false}
	if c, readErr := s.store.GetTaskControl(taskID); readErr == nil {
		response["status"] = c.Status
		response["line_id"] = c.LineID
		response["resume_block_reason"] = c.ResumeBlockReason
	}
	sendJSON(w, code, response)
}

func (s *Server) handleTaskPause(w http.ResponseWriter, r *http.Request) {
	s.handlePauseResume(w, r, false)
}
func (s *Server) handleTaskResume(w http.ResponseWriter, r *http.Request) {
	s.handlePauseResume(w, r, true)
}
func (s *Server) handlePauseResume(w http.ResponseWriter, r *http.Request, resume bool) {
	if r.Method != http.MethodPost {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешён только POST")
		return
	}
	taskID, err := strconv.Atoi(r.URL.Query().Get("task_id"))
	if err != nil || taskID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Неверный task_id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	var result core.TaskActionResult
	if resume {
		result, err = s.processor().ResumeTask(ctx, taskID)
	} else {
		result, err = s.processor().PauseTask(ctx, taskID)
	}
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	sendJSON(w, http.StatusOK, result)
}

func (s *Server) handleTaskStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Метод не поддерживается")
		return
	}
	taskID, err := strconv.Atoi(r.URL.Query().Get("task_id"))
	if err != nil || taskID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Неверный task_id")
		return
	}
	c, err := s.store.GetTaskControl(taskID)
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	if c.Status == models.TaskStateStopped {
		sendJSON(w, http.StatusOK, map[string]any{"task_id": taskID, "line_id": c.LineID, "status": "stopped"})
		return
	}
	if c.Status == models.TaskStateCompleted {
		s.taskControlError(w, taskID, storage.ErrTaskStateConflict)
		return
	}
	tp := s.processor()
	if err := tp.RequestTaskStop(c.LineID, taskID); err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	_ = s.store.SaveEventLog(&c.LineID, nil, "info", fmt.Sprintf("Задание #%d: запрошен СТОП", taskID))
	// An accepted STOP outlives a disconnected browser. Cleanup never runs in
	// detached goroutines that could later clear a new job's printer queue.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd, err := tp.AcquireTaskCommand(ctx, c.LineID, taskID, true)
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	defer cmd.Finish()
	fresh, err := s.store.GetTaskControl(taskID)
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	if fresh.Status == models.TaskStateStopped {
		sendJSON(w, http.StatusOK, map[string]any{"task_id": taskID, "line_id": c.LineID, "status": "stopped"})
		return
	}
	if err := tp.BlockLineFeed(ctx, c.LineID, taskID); err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	printers, err := s.store.GetPrintersByLine(c.LineID)
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	report := map[string]any{}
	var warnings []string
	failed := len(printers) == 0
	if failed {
		warnings = append(warnings, "Не найден состав принтеров для очистки")
	}
	returned := 0
	for _, cfg := range printers {
		p := s.manager.GetPrinter(cfg.ID)
		if p == nil {
			failed = true
			warnings = append(warnings, "Принтер "+cfg.Name+" недоступен")
			report[cfg.Name] = map[string]any{"status": "offline_skipped"}
			continue
		}
		lastIdx, pollErr := p.GetLastPrintedIndex()
		if pollErr != nil {
			warnings = append(warnings, cfg.Name+": "+pollErr.Error())
		}
		total, _ := p.GetTotalPrints()
		if pollErr == nil {
			res, reconcileErr := s.store.ReconcileAndFinalizeTaskCodes(taskID, cfg.ID, lastIdx)
			if reconcileErr != nil {
				warnings = append(warnings, reconcileErr.Error())
			} else {
				returned += res.ReturnedCodes
			}
		}
		clearErr := p.ClearQueue()
		state := "cleared"
		if clearErr != nil {
			failed = true
			state = "error"
			warnings = append(warnings, cfg.Name+": "+clearErr.Error())
		}
		report[cfg.Name] = map[string]any{"status": state, "last_printed_index": lastIdx, "hardware_counter": total}
		if total >= 0 {
			_ = s.store.RecordPrinterCounterSnapshot(taskID, c.LineID, cfg.ID, "stop", total)
		}
	}
	status := models.TaskStateStopping
	if !failed {
		if err := cmd.Commit(func() error {
			return s.store.TransitionTaskStatus(taskID, models.TaskStateStopping, models.TaskStateStopped)
		}); err != nil {
			s.taskControlError(w, taskID, err)
			return
		}
		status = models.TaskStateStopped
	}
	info, _ := s.store.GetTaskInfo(context.Background(), taskID)
	rnd, _ := s.store.GetRndTextByTask(taskID)
	response := map[string]any{"task_id": taskID, "line_id": c.LineID, "status": status, "timestamp": time.Now().Format(time.RFC3339), "total_confirmed": info["printed_count"], "remaining_pending": info["pending_count"], "buffer_reverted_total": returned, "printers_report": report, "rnd_text": rnd}
	if len(warnings) > 0 {
		response["warnings"] = warnings
	}
	_ = s.store.SaveEventLog(&c.LineID, nil, "info", fmt.Sprintf("Задание #%d: результат СТОП — %s", taskID, status))
	code := http.StatusOK
	if failed {
		code = http.StatusServiceUnavailable
		response["error"] = "Очистка принтеров не завершена; линия остаётся занятой, повторите СТОП"
	}
	sendJSON(w, code, response)
}
