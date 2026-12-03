package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"rovnoMark/internal/core"
	"rovnoMark/internal/core/marking"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strconv"
	"strings"
)

func (s *Server) handleTaskCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		sendJSONError(w, http.StatusMethodNotAllowed, "Only POST allowed")
		return
	}

	lineID, err := strconv.Atoi(r.URL.Query().Get("line_id"))
	if err != nil || lineID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Missing or invalid line_id parameter in URL")
		return
	}

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		slog.Error("TASK-CREATE: Ошибка чтения Body от 1С", "err", err)
		sendJSONError(w, http.StatusBadRequest, "Failed to read request body")
		return
	}

	var req struct {
		TemplateName     string            `json:"template_name"`
		DynamicFieldName string            `json:"dynamic_field_name"`
		StaticFields     map[string]string `json:"static_fields"`
		RndText          string            `json:"rnd_text"`
	}

	if err := json.Unmarshal(bodyBytes, &req); err != nil {
		slog.Warn("TASK-CREATE: Ошибка парсинга JSON от 1С", "err", err)
		sendJSONError(w, http.StatusBadRequest, "Invalid JSON structure")
		return
	}

	// Busy requests are rejected immediately, never queued behind STOP cleanup.
	busyID, err := s.store.GetActiveTaskByLine(lineID)
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if busyID != 0 {
		sendJSONError(w, http.StatusConflict, fmt.Sprintf("Линия %d уже занята задачей %d. Сначала остановите её.", lineID, busyID))
		return
	}
	command, err := s.processor().AcquireTaskCommand(r.Context(), lineID, 0, false)
	if err != nil {
		s.taskControlError(w, 0, err)
		return
	}
	defer command.Finish()

	activeID, err := s.store.GetActiveTaskByLine(lineID)
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка проверки занятости линии")
		return
	}
	if activeID != 0 {
		sendJSONError(w, http.StatusConflict, fmt.Sprintf("Линия %d уже занята задачей %d. Сначала остановите её.", lineID, activeID))
		return
	}

	printersInLine, err := s.store.GetPrintersByLine(lineID)
	if err != nil || len(printersInLine) == 0 {
		sendJSONError(w, http.StatusNotFound, "Линия пуста или не найдена")
		return
	}

	staticBytes, _ := json.Marshal(req.StaticFields)
	taskID, err := s.store.CreateTask(lineID, req.TemplateName, req.DynamicFieldName, string(staticBytes), req.RndText)
	if err != nil {
		if errors.Is(err, storage.ErrLineBusy) {
			activeID, _ := s.store.GetActiveTaskByLine(lineID)
			sendJSONError(w, http.StatusConflict, fmt.Sprintf("Линия %d уже занята задачей %d. Сначала остановите её.", lineID, activeID))
			return
		}
		sendJSONError(w, http.StatusInternalServerError, "Ошибка БД при создании задачи: "+err.Error())
		return
	}

	command.BindTask(int(taskID))

	badStatuses := []string{
		"TIMEOUT", "INITIALIZING", "STARTING",
		"ОФФЛАЙН", "OFFLINE", "ОШИБКА", "ERROR", "REFUSED",
	}

	for _, pCfg := range printersInLine {
		p := s.manager.GetPrinter(pCfg.ID)
		if p == nil {
			_ = s.store.TransitionTaskStatus(int(taskID), models.TaskStateInitializing, models.TaskStateFailed)
			sendJSONError(w, http.StatusConflict, fmt.Sprintf("Принтер %s не зарегистрирован в системе или отключен", pCfg.Name))
			return
		}

		status, err := p.GetStatus()
		checkString := strings.ToUpper(status)
		if err != nil {
			checkString = strings.ToUpper(err.Error())
		}

		for _, bad := range badStatuses {
			if strings.Contains(checkString, bad) {
				slog.Warn("Принтер забракован перед стартом задачи", "printer", pCfg.Name, "status", status, "err", err)
				_ = s.store.TransitionTaskStatus(int(taskID), models.TaskStateInitializing, models.TaskStateFailed)
				sendJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf(
					"Принтер %s не готов к работе (состояние: %s). Проверьте подключение.", pCfg.Name, status,
				))
				return
			}
		}

		if req.DynamicFieldName == "" {
			_ = p.ClearQueue()
			if err := p.SelectTemplate(req.TemplateName, req.StaticFields); err != nil {
				_ = s.store.TransitionTaskStatus(int(taskID), models.TaskStateInitializing, models.TaskStateFailed)
				sendJSONError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка установки шаблона на %s: %v", pCfg.Name, err))
				return
			}
		} else {
			selectFields := req.StaticFields
			if pCfg.DriverType == "videojet" {
				selectFields = nil
			}

			if err := p.SelectTemplate(req.TemplateName, selectFields); err != nil {
				_ = s.store.TransitionTaskStatus(int(taskID), models.TaskStateInitializing, models.TaskStateFailed)
				sendJSONError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка макета на %s: %v", pCfg.Name, err))
				return
			}

			compositeFields, _ := core.PrepareDynamicPipeline(req.DynamicFieldName, req.StaticFields, "")
			if err := p.InitSession(compositeFields, 1000, req.StaticFields); err != nil {
				_ = s.store.TransitionTaskStatus(int(taskID), models.TaskStateInitializing, models.TaskStateFailed)
				sendJSONError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка инициализации сессии на %s: %v", pCfg.Name, err))
				return
			}
		}
	}

	for _, pCfg := range printersInLine {
		p := s.manager.GetPrinter(pCfg.ID)
		if p == nil {
			continue
		}
		totalPrints, errTotal := p.GetTotalPrints()
		if errTotal != nil {
			totalPrints = -1
		}
		_ = s.store.RecordPrinterCounterSnapshot(int(taskID), lineID, pCfg.ID, "start", totalPrints)
		_ = s.store.SaveEventLog(&lineID, &pCfg.ID, "info", fmt.Sprintf("СТАРТ ЗАДАЧИ #%d: одометр %s = %d", taskID, pCfg.Name, totalPrints))
	}

	if err := command.Commit(func() error { return s.store.ActivateReadyTask(int(taskID)) }); err != nil {
		s.taskControlError(w, int(taskID), err)
		return
	}

	sendJSON(w, http.StatusOK, map[string]interface{}{
		"status":   "ready",
		"task_id":  taskID,
		"rnd_text": req.RndText,
	})
}

func (s *Server) handleTaskAppend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		sendJSONError(w, http.StatusMethodNotAllowed, "Only POST allowed")
		return
	}

	taskID, err := strconv.Atoi(r.URL.Query().Get("task_id"))
	if err != nil || taskID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Missing or invalid task_id parameter in URL")
		return
	}

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		sendJSONError(w, http.StatusBadRequest, "Failed to read request body")
		return
	}

	var rawReq struct {
		Codes []json.RawMessage `json:"codes"`
	}
	if err := json.Unmarshal(bodyBytes, &rawReq); err != nil {
		sendJSONError(w, http.StatusBadRequest, "Ошибка в структуре JSON")
		return
	}
	if len(rawReq.Codes) == 0 {
		sendJSONError(w, http.StatusBadRequest, "Пришел пустой массив кодов")
		return
	}

	inboundItems := make([]models.InboundCodeItem, 0, len(rawReq.Codes))
	for i, rawItem := range rawReq.Codes {
		var item models.InboundCodeItem
		var simpleCode string

		if errStr := json.Unmarshal(rawItem, &simpleCode); errStr == nil {
			item.Code = simpleCode
		} else {
			if errObj := json.Unmarshal(rawItem, &item); errObj != nil {
				sendJSONError(w, http.StatusBadRequest, fmt.Sprintf("Неверный формат элемента на индексе %d", i))
				return
			}
		}

		if s.validateGS1 {
			parsedMark, errVal := marking.ParseAndValidateShortGS1(item.Code)
			if errVal != nil {
				sendJSONError(w, http.StatusUnprocessableEntity, fmt.Sprintf(
					"Ошибка валидации кода маркировки на индексе %d: %v (значение: %s)", i, errVal, item.Code,
				))
				return
			}
			item.Code = parsedMark.ToDBFormat()
		} else {
			// Если валидация выключена — ВСЕ РАВНО нормализуем под единый канонический формат!
			item.Code = marking.NormalizeToCanonical(item.Code)
			// slog.Debug("Append: Коды нормализованы")
		}

		inboundItems = append(inboundItems, item)
	}

	c, err := s.store.GetTaskControl(taskID)
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	command, err := s.processor().AcquireTaskCommand(r.Context(), c.LineID, taskID, false)
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	defer command.Finish()
	err = command.Commit(func() error {
		var err error
		c, err = s.store.GetTaskControl(taskID)
		if err != nil {
			return err
		}
		if c.Status != models.TaskStateInitializing && c.Status != models.TaskStateActive && c.Status != models.TaskStatePausing && c.Status != models.TaskStatePaused {
			return storage.ErrTaskStateConflict
		}
		if err := s.store.AppendTaskCodes(taskID, inboundItems); err != nil {
			return err
		}
		if c.Status == models.TaskStateInitializing {
			if err := s.store.ActivateReadyTask(taskID); err != nil {
				return err
			}
			c.Status = models.TaskStateActive
		}
		return nil
	})
	if err != nil {
		s.taskControlError(w, taskID, err)
		return
	}
	pumperStarted := false
	if c.Status == models.TaskStateActive && c.ResumeBlockReason == "" && command.Check() == nil {
		s.processor().StartPumping(context.Background(), c.LineID, taskID)
		pumperStarted = s.processor().IsPumping(taskID)
	}

	rndText, _ := s.store.GetRndTextByTask(taskID)

	sendJSON(w, http.StatusOK, map[string]interface{}{
		"status":         "received",
		"count":          len(inboundItems),
		"pumper_started": pumperStarted,
		"task_status":    c.Status,
		"rnd_text":       rndText,
		"gs1_validated":  s.validateGS1,
	})
}

func (s *Server) handleTaskInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только метод GET")
		return
	}

	taskID, err := strconv.Atoi(r.URL.Query().Get("task_id"))
	if err != nil || taskID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Неверный формат параметра task_id")
		return
	}

	taskInfo, err := s.store.GetTaskInfo(r.Context(), taskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			sendJSONError(w, http.StatusNotFound, fmt.Sprintf("Задача с ID %d не найдена", taskID))
			return
		}
		sendJSONError(w, http.StatusInternalServerError, "Внутренняя ошибка сервера: "+err.Error())
		return
	}

	sendJSON(w, http.StatusOK, taskInfo)
}

func (s *Server) handleTaskActive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только метод GET")
		return
	}

	query := r.URL.Query()
	var lineID, printerID int
	var err error

	if l := query.Get("line_id"); l != "" {
		if lineID, err = strconv.Atoi(l); err != nil || lineID < 0 {
			sendJSONError(w, http.StatusBadRequest, "Неверный параметр line_id")
			return
		}
	}
	if p := query.Get("printer_id"); p != "" {
		if printerID, err = strconv.Atoi(p); err != nil || printerID < 0 {
			sendJSONError(w, http.StatusBadRequest, "Неверный параметр printer_id")
			return
		}
	}

	tasks, err := s.store.GetActiveTasks(lineID, printerID)
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка БД: "+err.Error())
		return
	}

	if len(tasks) == 0 {
		sendJSON(w, http.StatusOK, map[string]interface{}{
			"status":  "no_active_tasks",
			"message": "Активные задачи не найдены",
			"tasks":   []interface{}{},
		})
		return
	}

	for _, task := range tasks {
		controls, err := s.processor().TaskPauseControls(task["task_id"].(int))
		if err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения состояния задания: "+err.Error())
			return
		}
		task["can_pause"] = controls.CanPause
		task["can_resume"] = controls.CanResume
		task["command_pending"] = controls.Busy
		task["resume_block_reason"] = controls.Reason
	}
	sendJSON(w, http.StatusOK, tasks)
}

func (s *Server) handleCodeInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только GET")
		return
	}

	codeQuery := r.URL.Query().Get("dm")
	if codeQuery == "" {
		sendJSONError(w, http.StatusBadRequest, "Параметр dm не передан")
		return
	}

	info, err := s.store.GetCodePassport(codeQuery)
	if err != nil {
		sendJSONError(w, http.StatusNotFound, "Код не найден в базе данных")
		return
	}

	sendJSON(w, http.StatusOK, info)
}

func (s *Server) handleDashboardLive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только GET")
		return
	}

	liveData, err := s.store.GetLiveDashboardData()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка БД: "+err.Error())
		return
	}

	states, logs := s.manager.GetDashboardData()
	allPrintersConfig, _ := s.store.GetAllPrinters()

	printerCatalog := make(map[int]map[string]interface{})
	offlineCount := 0

	for _, printerConfig := range allPrintersConfig {
		if !printerConfig.IsActive {
			continue
		}
		printerState := states[printerConfig.ID]
		isOffline := strings.Contains(printerState.Status, "ОФФЛАЙН") || printerState.Status == "INITIALIZING"
		if isOffline {
			offlineCount++
		}

		printerCatalog[printerConfig.ID] = map[string]interface{}{
			"id":           printerConfig.ID,
			"name":         printerConfig.Name,
			"ip":           printerConfig.IP,
			"port":         printerConfig.Port,
			"driver_type":  printerConfig.DriverType,
			"is_active":    printerConfig.IsActive,
			"status":       printerState.Status,
			"ribbon":       printerState.Ribbon,
			"queue_free":   printerState.Queue,
			"cur_count":    printerState.CurCount,
			"cur_template": printerState.CurTemplate,
		}
	}

	summary := liveData["summary"].(map[string]interface{})
	summary["printers_offline"] = offlineCount
	summary["total_printers"] = len(allPrintersConfig)

	sendJSON(w, http.StatusOK, map[string]interface{}{
		"timestamp": liveData["timestamp"],
		"summary":   summary,
		"lines":     liveData["lines"],
		"printers":  printerCatalog,
		"logs":      logs,
	})
}

func (s *Server) handleTaskCodesDump(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только метод GET")
		return
	}

	taskIDStr := strings.TrimPrefix(r.URL.Path, "/api/task_codes/")
	if taskIDStr == "" || strings.Contains(taskIDStr, "/") {
		taskIDStr = r.URL.Query().Get("task_id")
	}

	taskID, err := strconv.Atoi(taskIDStr)
	if err != nil || taskID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Неверный или отсутствующий ID задания")
		return
	}

	codes, err := s.store.GetTaskCodesDump(taskID)
	if err != nil {
		slog.Error("API TASK-CODES-DUMP: Сбой вычитки", "task_id", taskID, "err", err)
		sendJSONError(w, http.StatusInternalServerError, "Ошибка БД: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(codes); err != nil {
		slog.Error("API TASK-CODES-DUMP: Сбой потоковой передачи JSON", "task_id", taskID, "err", err)
	}
}

func (s *Server) handleTaskCodesScanDump(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только метод GET")
		return
	}

	taskIDStr := strings.TrimPrefix(r.URL.Path, "/api/task_codes_scan/")
	if taskIDStr == "" || strings.Contains(taskIDStr, "/") {
		taskIDStr = r.URL.Query().Get("task_id")
	}

	taskID, err := strconv.Atoi(taskIDStr)
	if err != nil || taskID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Неверный или отсутствующий ID задания")
		return
	}

	scans, err := s.store.GetTaskScanReadsDump(taskID)
	if err != nil {
		slog.Error("API TASK-CODES-SCAN-DUMP: Сбой вычитки", "task_id", taskID, "err", err)
		sendJSONError(w, http.StatusInternalServerError, "Ошибка БД: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(scans); err != nil {
		slog.Error("API TASK-CODES-SCAN-DUMP: Сбой потоковой передачи JSON", "task_id", taskID, "err", err)
	}
}
