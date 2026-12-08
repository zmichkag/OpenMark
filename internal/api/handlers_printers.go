package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"strconv"
	"strings"
	"time"
)

func (s *Server) handlePrinters(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только GET")
		return
	}

	states, logs := s.manager.GetDashboardData()
	configs, err := s.store.GetAllPrinters()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения принтеров: "+err.Error())
		return
	}
	lines, err := s.store.GetAllLines()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения линий: "+err.Error())
		return
	}
	lineMap, err := s.store.GetPrinterLineMap()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения привязок: "+err.Error())
		return
	}
	scanners, err := s.store.GetAllScanners()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения сканеров: "+err.Error())
		return
	}

	type PrinterInfo struct {
		models.PrinterConfig
		models.PrinterState
	}

	type ScannerInfo struct {
		models.ScannerConfig
		core.ScannerStatus
		GoodScansTask int
	}
	type LineGroup struct {
		models.LineConfig
		Printers []PrinterInfo `json:"printers"`
		Scanners []ScannerInfo `json:"scanners"`
	}

	grouped := make(map[int][]PrinterInfo)
	scannersByLine := make(map[int][]ScannerInfo)
	scannerStates := make(map[int]core.ScannerStatus)
	if s.scannerMgr != nil {
		scannerStates = s.scannerMgr.GetDashboardData()
	}
	var allForUI []PrinterInfo
	for _, printerConfig := range configs {
		if !printerConfig.IsActive {
			continue
		}
		info := PrinterInfo{PrinterConfig: printerConfig, PrinterState: states[printerConfig.ID]}
		allForUI = append(allForUI, info)
		if lineID, ok := lineMap[printerConfig.ID]; ok {
			grouped[lineID] = append(grouped[lineID], info)
		}
	}
	for _, scannerConfig := range scanners {
		if !scannerConfig.IsActive {
			continue
		}
		activeTaskID, _ := s.store.GetActiveTaskByLine(scannerConfig.LineID)
		taskScans := s.store.GetScannerScansInTask(scannerConfig.ID, activeTaskID)

		scannersByLine[scannerConfig.LineID] = append(scannersByLine[scannerConfig.LineID], ScannerInfo{
			ScannerConfig: scannerConfig,
			ScannerStatus: scannerStates[scannerConfig.ID],
			GoodScansTask: taskScans,
		})
	}

	var responseLines []LineGroup
	for _, lineConfig := range lines {
		if !lineConfig.IsActive {
			continue
		}
		responseLines = append(responseLines, LineGroup{
			LineConfig: lineConfig,
			Printers:   grouped[lineConfig.ID],
			Scanners:   scannersByLine[lineConfig.ID],
		})
	}

	sendJSON(w, http.StatusOK, map[string]interface{}{
		"lines":        responseLines,
		"all_printers": allForUI,
		"logs":         logs,
	})
}

func (s *Server) handlePrintersAdd(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		sendJSONError(w, http.StatusMethodNotAllowed, "Only POST allowed")
		return
	}

	var req struct {
		models.PrinterConfig
		Unassign bool `json:"unassign"`
		LineID   int  `json:"line_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		sendJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	cfg := req.PrinterConfig
	if cfg.ID < 0 {
		sendJSONError(w, http.StatusBadRequest, "Некорректный ID принтера")
		return
	}
	if req.Unassign && (cfg.ID <= 0 || req.LineID != 0) {
		sendJSONError(w, http.StatusBadRequest, "Для снятия привязки нужен ID принтера без целевой линии")
		return
	}
	if req.LineID < 0 {
		sendJSONError(w, http.StatusBadRequest, "Некорректный ID линии")
		return
	}
	s.lineSettingsMu.Lock()
	defer s.lineSettingsMu.Unlock()
	if !s.requireIdlePrinterLines(w, cfg.ID, req.LineID) {
		return
	}

	var newID int64
	var err error
	if req.Unassign || req.LineID > 0 {
		newID, err = s.store.SavePrinterWithAssignment(cfg, req.LineID)
	} else {
		newID, err = s.store.SavePrinter(cfg)
	}
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if req.Unassign {
		if s.manager != nil {
			s.manager.RemovePrinter(int(newID))
		}
		sendJSON(w, http.StatusOK, map[string]interface{}{"printer_id": newID})
		return
	}

	cfg.ID = int(newID)

	// Создаем драйвер через централизованную фабрику
	drv := core.CreateDriver(cfg, s.store)
	if drv == nil {
		sendJSONError(w, http.StatusBadRequest, "Неизвестный тип драйвера: "+cfg.DriverType)
		return
	}

	s.manager.AddPrinter(cfg, drv)

	sendJSON(w, http.StatusOK, map[string]interface{}{"printer_id": newID})
}

func (s *Server) handleTemplates(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Только GET")
		return
	}

	idInt, err := strconv.Atoi(r.URL.Query().Get("printer_id"))
	if err != nil {
		sendJSONError(w, http.StatusBadRequest, "Неверный ID принтера")
		return
	}

	p := s.manager.GetPrinter(idInt)
	if p == nil {
		sendJSONError(w, http.StatusNotFound, "Принтер не найден в пуле активных устройств")
		return
	}

	templates, err := p.GetTemplates()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения шаблонов: "+err.Error())
		return
	}

	sendJSON(w, http.StatusOK, templates)
}

func (s *Server) handleTemplateFields(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Только GET")
		return
	}

	printerIDStr := r.URL.Query().Get("printer_id")
	templateName := r.URL.Query().Get("template")

	idInt, err := strconv.Atoi(printerIDStr)
	if err != nil || templateName == "" {
		sendJSONError(w, http.StatusBadRequest, "Неверный ID принтера или пустое имя шаблона")
		return
	}

	p := s.manager.GetPrinter(idInt)
	if p == nil {
		sendJSONError(w, http.StatusNotFound, "Принтер не найден")
		return
	}

	fields, err := p.GetTemplateFields(templateName)
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения полей: "+err.Error())
		return
	}

	sendJSON(w, http.StatusOK, fields)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	idInt, _ := strconv.Atoi(r.URL.Query().Get("printer_id"))
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || limit <= 0 {
		limit = 100
	}

	data, err := s.store.GetTelemetry(idInt, limit)
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	sendJSON(w, http.StatusOK, data)
}

func (s *Server) handleLogsHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только метод GET")
		return
	}

	query := r.URL.Query()
	var filter models.LogFilter

	if lineIDStr := query.Get("line_id"); lineIDStr != "" {
		if id, err := strconv.Atoi(lineIDStr); err == nil && id > 0 {
			filter.LineID = id
		}
	}
	if printerIDStr := query.Get("printer_id"); printerIDStr != "" {
		if id, err := strconv.Atoi(printerIDStr); err == nil && id > 0 {
			filter.PrinterID = id
		}
	}
	if typeStr := query.Get("type"); typeStr != "" {
		filter.EventType = strings.ToLower(typeStr)
	}
	if dateFromStr := query.Get("date_from"); dateFromStr != "" {
		if t, err := time.Parse(time.RFC3339, dateFromStr); err == nil {
			filter.DateFrom = t
		} else if t, err := time.Parse("2006-01-02 15:04:05", dateFromStr); err == nil {
			filter.DateFrom = t
		} else if t, err := time.Parse("2006-01-02", dateFromStr); err == nil {
			filter.DateFrom = t
		}
	}
	if dateToStr := query.Get("date_to"); dateToStr != "" {
		if t, err := time.Parse(time.RFC3339, dateToStr); err == nil {
			filter.DateTo = t
		} else if t, err := time.Parse("2006-01-02 15:04:05", dateToStr); err == nil {
			filter.DateTo = t
		} else if t, err := time.Parse("2006-01-02", dateToStr); err == nil {
			filter.DateTo = t.Add(23*time.Hour + 59*time.Minute + 59*time.Second)
		}
	}
	if limitStr := query.Get("limit"); limitStr != "" {
		if lim, err := strconv.Atoi(limitStr); err == nil && lim > 0 {
			filter.Limit = lim
		}
	}
	if offsetStr := query.Get("offset"); offsetStr != "" {
		if off, err := strconv.Atoi(offsetStr); err == nil && off >= 0 {
			filter.Offset = off
		}
	}

	logs, err := s.store.GetEventLogsHistory(filter)
	if err != nil {
		slog.Error("API LOGS-HISTORY Error", "err", err)
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения данных: "+err.Error())
		return
	}

	sendJSON(w, http.StatusOK, map[string]interface{}{
		"status": "ok",
		"count":  len(logs),
		"filter": filter,
		"items":  logs,
	})
}
