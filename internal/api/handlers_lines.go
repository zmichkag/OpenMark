package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"rovnoMark/internal/models"
	"strconv"
)

func (s *Server) handleLines(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		lines, err := s.store.GetAllLines()
		if err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка получения линий: "+err.Error())
			return
		}
		sendJSON(w, http.StatusOK, lines)

	case http.MethodPost:
		var req struct {
			models.LineConfig
			IsActive *bool `json:"is_active"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			sendJSONError(w, http.StatusBadRequest, "Ошибка парсинга JSON: "+err.Error())
			return
		}

		s.lineSettingsMu.Lock()
		defer s.lineSettingsMu.Unlock()

		l := req.LineConfig
		if req.IsActive != nil {
			l.IsActive = *req.IsActive
		}
		if l.ID > 0 {
			active, err := s.store.GetLineActivity(l.ID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения линии: "+err.Error())
				return
			}
			if err == nil && (req.IsActive == nil || l.IsActive == active) {
				if err := s.store.SaveLineMetadata(l); err != nil {
					sendJSONError(w, http.StatusInternalServerError, "Ошибка сохранения линии: "+err.Error())
					return
				}
				sendJSON(w, http.StatusOK, map[string]string{"status": "ok"})
				return
			}
		}
		if !s.requireIdleLines(w, l.ID) {
			return
		}
		if err := s.store.SaveLine(l); err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка сохранения линии: "+err.Error())
			return
		}

		sendJSON(w, http.StatusOK, map[string]string{"status": "ok"})

	default:
		sendJSONError(w, http.StatusMethodNotAllowed, "Метод не поддерживается")
	}
}

func (s *Server) handleAssignments(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		data, err := s.store.GetAssignments()
		if err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка получения данных: "+err.Error())
			return
		}
		sendJSON(w, http.StatusOK, data)

	case http.MethodPost:
		var req struct {
			LineID    int    `json:"line_id"`
			PrinterID int    `json:"printer_id"`
			Role      string `json:"role"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			sendJSONError(w, http.StatusBadRequest, "Ошибка парсинга JSON: "+err.Error())
			return
		}
		if req.LineID <= 0 || req.PrinterID <= 0 {
			sendJSONError(w, http.StatusBadRequest, "Требуются ID принтера и линии")
			return
		}
		s.lineSettingsMu.Lock()
		defer s.lineSettingsMu.Unlock()
		if !s.requireIdlePrinterLines(w, req.PrinterID, req.LineID) {
			return
		}
		if err := s.store.MovePrinterToLine(req.LineID, req.PrinterID, req.Role); err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка БД: "+err.Error())
			return
		}

		sendJSON(w, http.StatusOK, map[string]interface{}{
			"status":     "assigned",
			"line_id":    req.LineID,
			"printer_id": req.PrinterID,
		})

	case http.MethodDelete:
		printerID, err := strconv.Atoi(r.URL.Query().Get("printer_id"))
		if err != nil || printerID <= 0 {
			sendJSONError(w, http.StatusBadRequest, "Некорректный printer_id")
			return
		}
		s.lineSettingsMu.Lock()
		defer s.lineSettingsMu.Unlock()
		if !s.requireIdlePrinterLines(w, printerID, 0) {
			return
		}
		if err := s.store.UnassignPrinter(printerID); err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка снятия привязки: "+err.Error())
			return
		}
		if s.manager != nil {
			s.manager.RemovePrinter(printerID)
		}
		w.WriteHeader(http.StatusNoContent)

	default:
		sendJSONError(w, http.StatusMethodNotAllowed, "Метод не поддерживается")
	}
}
