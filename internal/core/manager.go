package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"rovnoMark/internal/drivers/bizerba"
	"rovnoMark/internal/drivers/valentine"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Printer interface {
	GetStatus() (string, error)
	PrintTemplate(template string, fields map[string]string) error
	PrintBatchIndexed(fieldName string, startIndex int, codes []string) (int, error)
	GetLastPrintedIndex() (int, error)
	GetTotalPrints() (int64, error)
	GetTemplates() ([]string, error)
	GetTemplateFields(templateName string) ([]string, error)
	GetRemainingRibbon() (string, error)
	GetQueueCapacity(queueName string) (string, error)
	GetPrintSpeed() (string, error)
	GetCurrentPrintCount() (string, error)
	GetCurrentTemplate() (string, error)
	ClearQueue() error
	GetBufferFreeSpace() (int, error)
	UpdateStaticFields(fields map[string]string) error
	InitSession(fieldName string, maxQueue int, staticFields map[string]string) error
	SelectTemplate(template string, fields map[string]string) error
}

func (pm *PrinterManager) GetPrinterConfig(id int) (models.PrinterConfig, bool) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	cfg, ok := pm.configs[id]
	return cfg, ok
}

type TaskProcessor struct {
	Store          *storage.Store
	Manager        *PrinterManager
	activeMu       sync.Mutex
	activeTasks    map[int]int
	feedMu         sync.Mutex
	feedGates      map[int]*feedGate
	commandMu      sync.Mutex
	commands       map[int]*lineCommands
	pauseMu        sync.Mutex
	pauseSnapshots map[int]*taskPauseSnapshot
	equipmentMu    sync.RWMutex
}

func (tp *TaskProcessor) StartPumping(ctx context.Context, lineID int, taskID int) {
	c, err := tp.Store.GetTaskControl(taskID)
	if err != nil || c.LineID != lineID || c.Status != models.TaskStateActive || c.ResumeBlockReason != "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	tp.activeMu.Lock()
	if tp.activeTasks == nil {
		tp.activeTasks = make(map[int]int)
	}

	if tp.activeTasks[taskID] > 0 {
		tp.activeMu.Unlock()
		slog.Debug("Pumper: Насос для этой задачи уже работает", "task_id", taskID)
		return
	}

	tp.activeTasks[taskID] = 1
	tp.activeMu.Unlock()

	printers, err := tp.Store.GetPrintersByLine(lineID)
	if err != nil || len(printers) == 0 {
		slog.Error("Pumper: Не найдены принтеры для линии", "line_id", lineID, "err", err)
		tp.stopTaskTracking(taskID)
		return
	}

	hasSpecializedDriver := false
	var workers []func()

	for _, pCfg := range printers {
		switch pCfg.DriverType {
		case "bizerba":
			hasSpecializedDriver = true
			pPrinter := tp.Manager.GetPrinter(pCfg.ID)
			if bDriver, ok := pPrinter.(*bizerba.Driver); ok {
				bDriver.SetSendGuard(func() (func(), bool) {
					release, err := tp.beginLineFeed(lineID, taskID)
					return release, err == nil
				})
				bDriver.SetSendFailureHandler(func(err error) { tp.blockDeliveryFailure(lineID, taskID, err) })
				slog.Info("Pumper: Запуск Bizerba Fast Loop", "printer", pCfg.Name, "printer_id", pCfg.ID)
				workers = append(workers, func() { tp.RunBizerbaFastPumper(ctx, lineID, taskID, pCfg.ID, bDriver) })
			}

		case "valentine_nice", "valentin", "valentine":
			hasSpecializedDriver = true
			pPrinter := tp.Manager.GetPrinter(pCfg.ID)
			if vDriver, ok := pPrinter.(*valentine.NiceLabelDriver); ok {
				limit := pCfg.GetEffectiveBufferLimit()
				lead := pCfg.GetEffectiveLeadLoop()
				mode := pCfg.GetEffectivePumperMode()

				slog.Info("Pumper: Запуск Valentin",
					"mode", mode,
					"printer", pCfg.Name,
					"buffer_limit", limit,
					"lead_loop", lead,
				)

				if mode == models.ModeRibbonBuffer {
					workers = append(workers, func() { tp.pumpValentinRibbonBuffer(ctx, lineID, taskID, pCfg.ID, pCfg.Role, vDriver, limit, lead) })
				} else {
					workers = append(workers, func() { tp.pumpValentinFastLoop(ctx, lineID, taskID, pCfg.ID, pCfg.Role, vDriver, limit, lead) })
				}
			}
		}
	}

	if hasSpecializedDriver {
		tp.activeMu.Lock()
		tp.activeTasks[taskID] = len(workers)
		if len(workers) == 0 {
			delete(tp.activeTasks, taskID)
		}
		tp.activeMu.Unlock()
		for _, worker := range workers {
			go worker()
		}
		return
	}

	slog.Info("Pumper: Запуск стандартного пачечного насоса", "line_id", lineID, "task_id", taskID)
	go tp.RunDefaultPumper(ctx, lineID, taskID)
}

func (tp *TaskProcessor) IsPumping(taskID int) bool {
	tp.activeMu.Lock()
	defer tp.activeMu.Unlock()
	return tp.activeTasks[taskID] > 0
}

// ----------------------------------------------------------------------------
// РЕЖИМ 1: Классический реактивный (Fast Single) - строго 1 шт под датчик
// ----------------------------------------------------------------------------
// internal/core/manager.go

func (tp *TaskProcessor) pumpValentinFastLoop(ctx context.Context, lineID, taskID, printerID int, role string, driver *valentine.NiceLabelDriver, bufferLimit, leadLoop int) {
	defer tp.stopTaskTracking(taskID)
	tp.pumpValentin(ctx, lineID, taskID, printerID, role, driver, false, 1)
}

func (tp *TaskProcessor) pumpValentinRibbonBuffer(ctx context.Context, lineID, taskID, printerID int, role string, driver *valentine.NiceLabelDriver, bufferLimit, leadLoop int) {
	defer tp.stopTaskTracking(taskID)
	tp.pumpValentin(ctx, lineID, taskID, printerID, role, driver, true, leadLoop)
}

// Keep refill debt while paused: observing a print must not consume the need
// for a replacement code until that replacement has actually been sent.
func (tp *TaskProcessor) pumpValentin(ctx context.Context, lineID, taskID, printerID int, role string, driver *valentine.NiceLabelDriver, hostDriven bool, initial int) {
	printers, err := tp.Store.GetPrintersByLine(lineID)
	if err != nil {
		return
	}
	single := len(printers) <= 1
	lastCount, debt := -1, initial
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			status, err := tp.Store.GetTaskStatus(taskID)
			if err != nil || taskTerminal(status) {
				return
			}
			countStr, err := driver.GetCurrentPrintCount()
			if err != nil {
				tp.blockDeliveryFailure(lineID, taskID, err)
				continue
			}
			count, err := strconv.Atoi(countStr)
			if err != nil {
				tp.blockDeliveryFailure(lineID, taskID, err)
				continue
			}
			if lastCount >= 0 && count < lastCount {
				tp.blockDeliveryFailure(lineID, taskID, fmt.Errorf("счётчик принтера сброшен"))
				continue
			}
			if lastCount >= 0 {
				debt += count - lastCount
			}
			lastCount = count
			if _, err := tp.Store.MarkAsPrinted(taskID, printerID, count); err != nil {
				tp.blockDeliveryFailure(lineID, taskID, err)
				continue
			}
			for debt > 0 {
				err := tp.pushSingleValentinCode(lineID, taskID, printerID, role, driver, hostDriven, single)
				if err != nil {
					break
				}
				debt--
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
		}
	}
}

func (tp *TaskProcessor) pushSingleValentinCode(lineID, taskID, printerID int, role string, driver *valentine.NiceLabelDriver, hostDriven, single bool) error {
	return tp.withLineFeed(lineID, taskID, func() error {
		var codes []models.TaskCode
		var err error
		if single || strings.EqualFold(strings.TrimSpace(role), "SINGLE") || role == "" {
			codes, err = tp.Store.FetchAndAssignCodes(taskID, printerID, 1)
		} else {
			codes, err = tp.Store.FetchAndAssignCodesAlternating(taskID, printerID, role, 1)
		}
		if err != nil {
			return err
		}
		if len(codes) == 0 {
			return errNoPendingCodes
		}
		code := strings.TrimSpace(strings.SplitN(codes[0].Code, "|", 2)[0])
		loaded, sendErr := driver.PrintBatchIndexedMode("20", codes[0].PrinterIndex, []string{code}, hostDriven)
		if err := tp.Store.RecordDeliveryResult(taskID, printerID, codes, loaded); err != nil {
			return err
		}
		if sendErr != nil {
			return sendErr
		}
		if loaded != 1 {
			return fmt.Errorf("принтер %d не подтвердил приём кода", printerID)
		}
		return nil
	})
}

func (tp *TaskProcessor) RunDefaultPumper(ctx context.Context, lineID, taskID int) {
	defer tp.stopTaskTracking(taskID)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			status, err := tp.Store.GetTaskStatus(taskID)
			if err != nil || taskTerminal(status) {
				return
			}
			printers, err := tp.Store.GetPrintersByLine(lineID)
			if err != nil {
				continue
			}
			for _, cfg := range printers {
				if err := tp.sendBatch(lineID, taskID, cfg, len(printers) == 1, 30); err != nil && !errors.Is(err, ErrLineFeedBlocked) {
					slog.Error("Ошибка подачи", "task_id", taskID, "printer_id", cfg.ID, "err", err)
				}
			}
		}
	}
}

func (tp *TaskProcessor) stopTaskTracking(taskID int) {
	tp.activeMu.Lock()
	if tp.activeTasks[taskID] > 1 {
		tp.activeTasks[taskID]--
	} else {
		delete(tp.activeTasks, taskID)
	}
	tp.activeMu.Unlock()
}

func (tp *TaskProcessor) RunBizerbaFastPumper(ctx context.Context, lineID, taskID, printerID int, driver *bizerba.Driver) {
	defer tp.stopTaskTracking(taskID)
	cfg, ok := tp.Manager.GetPrinterConfig(printerID)
	if !ok {
		return
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			status, err := tp.Store.GetTaskStatus(taskID)
			if err != nil || taskTerminal(status) {
				return
			}
			if err := tp.sendBatch(lineID, taskID, cfg, true, 5); err != nil && !errors.Is(err, ErrLineFeedBlocked) {
				slog.Error("Ошибка подачи Bizerba", "task_id", taskID, "err", err)
			}
		}
	}
}

type PrinterManager struct {
	faultHandler func(int, error)
	mu           sync.RWMutex
	printers     map[int]Printer
	configs      map[int]models.PrinterConfig
	states       map[int]models.PrinterState
	logs         []models.LogEntry
}

func NewPrinterManager() *PrinterManager {
	return &PrinterManager{
		printers: make(map[int]Printer),
		configs:  make(map[int]models.PrinterConfig),
		states:   make(map[int]models.PrinterState),
		logs:     make([]models.LogEntry, 0),
	}
}

func (pm *PrinterManager) AddPrinter(config models.PrinterConfig, p Printer) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	if previous := pm.printers[config.ID]; previous != nil {
		if closer, ok := previous.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil {
				slog.Error("Ошибка закрытия прежнего драйвера", "printer_id", config.ID, "err", err)
			}
		}
	}

	pm.configs[config.ID] = config
	pm.printers[config.ID] = p
	pm.states[config.ID] = models.PrinterState{Status: "INITIALIZING", Ribbon: "?", Queue: "?"}

	if config.IsActive {
		if starter, ok := p.(interface{ Start() }); ok {
			starter.Start()
		}
	}

	pID := config.ID
	pm.addLogNoLock(nil, &pID, nil, "info", fmt.Sprintf("Принтер %s добавлен (%s)", config.Name, config.IP))
}

func (pm *PrinterManager) GetPrinter(id int) Printer {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.printers[id]
}

func (pm *PrinterManager) CloseAll() error {
	pm.mu.RLock()
	printers := make([]Printer, 0, len(pm.printers))
	for _, printer := range pm.printers {
		printers = append(printers, printer)
	}
	pm.mu.RUnlock()

	var closeErrors []error
	for _, printer := range printers {
		if closer, ok := printer.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil {
				closeErrors = append(closeErrors, err)
			}
		}
	}
	return errors.Join(closeErrors...)
}

func (pm *PrinterManager) GetDashboardData() (map[int]models.PrinterState, []models.LogEntry) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	statesCopy := make(map[int]models.PrinterState)
	for k, v := range pm.states {
		statesCopy[k] = v
	}
	logsCopy := make([]models.LogEntry, len(pm.logs))
	copy(logsCopy, pm.logs)

	return statesCopy, logsCopy
}

func (pm *PrinterManager) StartTelemetryCollector(store *storage.Store, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		for range ticker.C {
			pm.mu.RLock()
			snapshot := make(map[int]models.PrinterState)
			for id, state := range pm.states {
				snapshot[id] = state
			}
			pm.mu.RUnlock()

			for id, state := range snapshot {
				_ = store.SaveTelemetry(id, state.CurCount, state.Ribbon, state.Status, state.CurTemplate)
			}
		}
	}()
}

func (pm *PrinterManager) BackgroundPoller(ctx context.Context, store *storage.Store) {
	slog.Info("ПОЛЛЕР ПРОСНУЛСЯ")
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("ПОЛЛЕР ОСТАНОВЛЕН")
			return
		case <-ticker.C:
		}

		pm.mu.RLock()
		var ids []int
		for id := range pm.printers {
			ids = append(ids, id)
		}
		pm.mu.RUnlock()

		lineMap, err := store.GetPrinterLineMap()
		if err != nil {
			continue
		}

		for _, id := range ids {
			pm.mu.RLock()
			p := pm.printers[id]
			cfg := pm.configs[id]
			pm.mu.RUnlock()

			if !cfg.IsActive {
				continue
			}

			status, err := p.GetStatus()
			upper := strings.ToUpper(status)
			if strings.Contains(upper, "ОШИБ") || strings.Contains(upper, "ERROR") || strings.Contains(upper, "OFFLINE") || strings.Contains(upper, "ОФФЛАЙН") {
				pm.reportPrinterFault(id, fmt.Errorf("состояние принтера: %s", status))
			}
			if err != nil {
				pm.reportPrinterFault(id, err)
			}
			if continuity, ok := p.(interface{ QueueContinuityError() error }); ok {
				pm.reportPrinterFault(id, continuity.QueueContinuityError())
			}
			var ribbon, queue, speed, curCount, curTemplate string

			if err == nil {
				ribbon, _ = p.GetRemainingRibbon()

				free, errSpace := p.GetBufferFreeSpace()
				if errSpace == nil {
					queue = strconv.Itoa(free)
				} else {
					queue = "N/A"
					pm.reportPrinterFault(id, errSpace)
				}

				speed, _ = p.GetPrintSpeed()
				curCount, _ = p.GetCurrentPrintCount()
				curTemplate, _ = p.GetCurrentTemplate()

				if lineMap != nil {
					if lineID, ok := lineMap[id]; ok {
						activeTaskID, errTask := store.GetActiveTaskByLine(lineID)
						if errTask == nil && activeTaskID > 0 {
							lastPrintedIdx, errIdx := p.GetLastPrintedIndex()
							if errIdx == nil && lastPrintedIdx >= 0 {
								affected, errMark := store.MarkAsPrinted(activeTaskID, cfg.ID, lastPrintedIdx)
								if errMark == nil && affected > 0 {
									slog.Info("[POLLER-SYNC] Коды подтверждены печатью",
										"printer", cfg.Name,
										"printer_id", cfg.ID,
										"task_id", activeTaskID,
										"last_index", lastPrintedIdx,
										"confirmed_now", affected,
									)
								}
								if lastCode, pTime, errLast := store.GetLastPrintedCodeForPrinter(activeTaskID, cfg.ID); errLast == nil {
									pm.mu.Lock()
									st := pm.states[id]
									st.LastPrintedCode = lastCode
									st.LastPrintedAt = pTime
									st.LastPrintedIndex = lastPrintedIdx
									pm.states[id] = st
									pm.mu.Unlock()
								}
							}
						}
					}
				}
			}

			pm.mu.Lock()
			oldState := pm.states[id]
			pID := id
			var lIDPtr *int
			if lineMap != nil {
				if lID, ok := lineMap[id]; ok {
					lIDPtr = &lID
				}
			}

			if oldState.CurTemplate != "" && oldState.CurTemplate != curTemplate && curTemplate != "N/A" {
				pm.addLogNoLock(store, &pID, lIDPtr, "info", fmt.Sprintf("СМЕНА МАКЕТА: %s -> %s", oldState.CurTemplate, curTemplate))
			}

			newState := models.PrinterState{
				LastTemplate:     oldState.LastTemplate,
				LastStaticHash:   oldState.LastStaticHash,
				LastPrintedCode:  oldState.LastPrintedCode,
				LastPrintedIndex: oldState.LastPrintedIndex,
				LastPrintedAt:    oldState.LastPrintedAt,
			}

			isOfflineNow := err != nil
			wasOffline := strings.Contains(oldState.Status, "ОФФЛАЙН") || oldState.Status == "INITIALIZING"

			if isOfflineNow && !wasOffline {
				pm.addLogNoLock(store, &pID, lIDPtr, "error", fmt.Sprintf("ПОТЕРЯ СВЯЗИ: %v", err))
				newState.Status = fmt.Sprintf("ОФФЛАЙН: %v", err)
				newState.Ribbon = "N/A"
				newState.Queue = "N/A"
				newState.Speed = "N/A"
				newState.CurCount = "N/A"
				newState.CurTemplate = "N/A"
			} else if !isOfflineNow && wasOffline && oldState.Status != "INITIALIZING" {
				pm.addLogNoLock(store, &pID, lIDPtr, "success", "Связь восстановлена. Статус: "+status)
				newState.Status = status
				newState.Ribbon = ribbon
				newState.Queue = queue
				newState.Speed = speed
				newState.CurCount = curCount
				newState.CurTemplate = curTemplate
			} else if isOfflineNow {
				newState.Status = oldState.Status
			} else {
				newState.Status = status
				newState.Ribbon = ribbon
				newState.Queue = queue
				newState.Speed = speed
				newState.CurCount = curCount
				newState.CurTemplate = curTemplate
			}

			pm.states[id] = newState
			pm.mu.Unlock()
		}
	}
}

func (pm *PrinterManager) addLogNoLock(store *storage.Store, printerID *int, lineID *int, eventType string, event string) {
	printerName := "Система"
	if printerID != nil {
		if cfg, ok := pm.configs[*printerID]; ok {
			printerName = cfg.Name
		} else {
			printerName = fmt.Sprintf("Принтер #%d", *printerID)
		}
	}

	entry := models.LogEntry{
		Time:    time.Now().Format("15:04:05"),
		Printer: printerName,
		Event:   event,
	}
	pm.logs = append([]models.LogEntry{entry}, pm.logs...)
	if len(pm.logs) > 50 {
		pm.logs = pm.logs[:50]
	}

	if store != nil {
		go func() {
			_ = store.SaveEventLog(lineID, printerID, eventType, event)
		}()
	}
}

func (pm *PrinterManager) GetPrinterState(id int) models.PrinterState {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.states[id]
}

func (pm *PrinterManager) UpdatePrinterDeltaState(id int, template, staticHash string) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	state := pm.states[id]
	state.LastTemplate = template
	state.LastStaticHash = staticHash
	pm.states[id] = state
}

func PrepareDynamicPipeline(dynamicFieldName string, staticFields map[string]string, czCode string) (string, string) {
	var keys []string
	for k := range staticFields {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	fieldNames := []string{dynamicFieldName}
	for _, k := range keys {
		fieldNames = append(fieldNames, k)
	}
	compositeFields := strings.Join(fieldNames, ";")

	values := []string{czCode}
	for _, k := range keys {
		cleanVal := strings.ReplaceAll(staticFields[k], "|", "")
		values = append(values, cleanVal)
	}
	compositePayload := strings.Join(values, "|")

	return compositeFields, compositePayload
}
