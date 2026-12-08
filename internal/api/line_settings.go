package api

import (
	"fmt"
	"net/http"
	"rovnoMark/internal/models"
)

// Вызывается под lineSettingsMu, которая остаётся захваченной до окончания сохранения.
func (s *Server) requireIdleLines(w http.ResponseWriter, lineIDs ...int) bool {
	for _, lineID := range lineIDs {
		if lineID <= 0 {
			continue
		}
		taskID, err := s.store.GetActiveTaskByLine(lineID)
		if err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка проверки занятости линии: "+err.Error())
			return false
		}
		if taskID != 0 {
			sendJSON(w, http.StatusConflict, map[string]interface{}{
				"error":   fmt.Sprintf("Линия №%d занята заданием №%d. Рабочие настройки сейчас недоступны.", lineID, taskID),
				"line_id": lineID,
				"task_id": taskID,
			})
			return false
		}
	}
	return true
}

func (s *Server) requireIdlePrinterLines(w http.ResponseWriter, printerID, targetLineID int) bool {
	var lineIDs []int
	if printerID != 0 {
		var err error
		lineIDs, err = s.store.GetPrinterLineIDs(printerID)
		if err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения привязок принтера: "+err.Error())
			return false
		}
	}
	return s.requireIdleLines(w, append(lineIDs, targetLineID)...)
}

func (s *Server) activateTask(taskID int) {
	s.lineSettingsMu.Lock()
	defer s.lineSettingsMu.Unlock()
	_ = s.store.SetTaskStatus(taskID, models.TaskStateActive)
}
