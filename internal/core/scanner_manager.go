package core

import (
	"context"
	"fmt"
	"log/slog"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"sync"
	"time"
)

// ScanEvent описывает событие считывания кода камерой/сканером
type ScanEvent struct {
	ScannerID     string
	Code          string
	RawData       []byte
	Timestamp     time.Time
	IsNoRead      bool
	KI            string
	Task          storage.ScanTask
	Discontinuity bool
}

// ScannerStatus содержит оперативную телеметрию устройства технического зрения
type ScannerStatus struct {
	Online        bool      `json:"online"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	LastReadAt    time.Time `json:"last_read_at"`
	LastCode      string    `json:"last_code"`
	LastError     string    `json:"last_error,omitempty"`
	TotalScans    int64     `json:"total_scans"`
	GoodScans     int64     `json:"good_scans"`
	NoReads       int64     `json:"no_reads"`
}

// Scanner — аппаратный контракт драйвера сканера / камеры
type Scanner interface {
	GetStatus(ctx context.Context) (ScannerStatus, error)
	Events() <-chan ScanEvent
	SoftwareTrigger(ctx context.Context) error
	Close() error
}

// ScannerManager управляет пулом подключенных сканеров и обработкой входящих кодов
type ScannerManager struct {
	mu        sync.RWMutex
	lifecycle sync.Mutex
	store     *storage.Store
	scanners  map[int]*scannerSession
	onScan    ScanHook
}

type scannerSession struct {
	scanner  Scanner
	config   models.ScannerConfig
	detector *duplicateDetector
	done     chan struct{}
}

// ScanVerdict — классифицированный исход считывания для контура верификации (LineGuard).
type ScanVerdict string

const (
	VerdictOK        ScanVerdict = "ok"
	VerdictNoRead    ScanVerdict = "no_read"
	VerdictDuplicate ScanVerdict = "duplicate"
	VerdictForeign   ScanVerdict = "foreign"
)

// ScanHook вызывается менеджером сканеров при каждом значимом событии камеры.
type ScanHook func(cfg models.ScannerConfig, event ScanEvent, read *models.ScannerRead, verdict ScanVerdict)

// NewScannerManager создает экземпляр менеджера сканеров
func NewScannerManager(store *storage.Store) *ScannerManager {
	return &ScannerManager{
		store:    store,
		scanners: make(map[int]*scannerSession),
	}
}

func (manager *ScannerManager) WatchScanTask(config models.ScannerConfig) func(time.Time) storage.ScanTask {
	if _, enabled := config.FreeRunDuplicates(); enabled {
		return manager.store.WatchScanTask(config.LineID)
	}
	return nil
}

// SetScanHook регистрирует обработчик событий сканирования (например, LineGuard).
func (manager *ScannerManager) SetScanHook(hook ScanHook) {
	manager.mu.Lock()
	manager.onScan = hook
	manager.mu.Unlock()
}

func (manager *ScannerManager) emitHook(cfg models.ScannerConfig, event ScanEvent, read *models.ScannerRead, verdict ScanVerdict) {
	manager.mu.RLock()
	hook := manager.onScan
	manager.mu.RUnlock()

	if hook != nil {
		hook(cfg, event, read, verdict)
	}
}

// AddScanner регистрирует сканер и запускает чтение его потока событий
func (manager *ScannerManager) AddScanner(config models.ScannerConfig, open func() Scanner) {
	manager.lifecycle.Lock()
	defer manager.lifecycle.Unlock()
	manager.mu.RLock()
	previous := manager.scanners[config.ID]
	manager.mu.RUnlock()
	if previous != nil {
		_ = previous.scanner.Close()
		<-previous.done
	}
	session := &scannerSession{scanner: open(), config: config, done: make(chan struct{})}
	if _, enabled := config.FreeRunDuplicates(); enabled {
		session.detector = &duplicateDetector{}
		if previous != nil && previous.detector != nil {
			old := previous.config
			if old.LineID == config.LineID && old.DriverType == config.DriverType &&
				old.Address == config.Address && old.Port == config.Port {
				session.detector = previous.detector
				session.detector.resetContinuity()
			}
		}
	}
	manager.mu.Lock()
	manager.scanners[config.ID] = session
	manager.mu.Unlock()
	go manager.consume(session)
}

// RemoveScanner останавливает драйвер и удаляет сканер из активного пула.
func (manager *ScannerManager) RemoveScanner(scannerID int) error {
	manager.lifecycle.Lock()
	defer manager.lifecycle.Unlock()
	manager.mu.Lock()
	session := manager.scanners[scannerID]
	delete(manager.scanners, scannerID)
	manager.mu.Unlock()
	if session == nil {
		return nil
	}
	err := session.scanner.Close()
	<-session.done
	return err
}

// consume вычитывает события из канала сканера, фиксирует в БД с учётом trigger_mode
// и передаёт вердикт в контур верификации.
func (manager *ScannerManager) consume(session *scannerSession) {
	defer close(session.done)
	config := session.config
	triggerMode := config.GetTriggerMode()
	settings, _ := config.FreeRunDuplicates()

	for event := range session.scanner.Events() {
		if session.detector != nil {
			manager.processStreamFrame(config, session.detector, event, settings.MinNoReads)
			continue
		}
		if event.IsNoRead {
			// В режиме FreeRun пустые кадры между пачками не пишем в БД и не считаем браком.
			if triggerMode == models.TriggerModeFreeRun {
				continue
			}

			// В режиме Hardware каждый NoRead — реальный пропуск под датчиком.
			read, err := manager.store.RecordScannerNoRead(config, event.RawData, event.Timestamp)
			if err != nil {
				slog.Error("Ошибка фиксации NoRead сканера", "scanner", config.Name, "err", err)
			}
			manager.emitHook(config, event, read, VerdictNoRead)
			continue
		}

		read, err := manager.store.RecordScannerRead(config, event.Code, event.RawData, event.Timestamp)
		if err != nil {
			slog.Error("Ошибка фиксации чтения сканера", "scanner", config.Name, "err", err)
			continue
		}
		slog.Debug("Код считан сканером",
			"scanner", config.Name,
			"task_id", read.TaskID,
			"match_status", read.MatchStatus,
		)
		manager.emitHook(config, event, read, VerdictOK)
	}
}

// StartPoller запускает периодический сбор телеметрии с камер
func (manager *ScannerManager) StartPoller(ctx context.Context) {
	slog.Info("SCANNER-POLLER: Запущен мониторинг состояния камер")
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = manager.GetDashboardData()
		}
	}
}

// GetDashboardData опрашивает все зарегистрированные сканеры
func (manager *ScannerManager) GetDashboardData() map[int]ScannerStatus {
	manager.mu.RLock()
	scanners := make(map[int]Scanner, len(manager.scanners))
	for id, session := range manager.scanners {
		scanners[id] = session.scanner
	}
	manager.mu.RUnlock()

	statuses := make(map[int]ScannerStatus, len(scanners))
	for id, scanner := range scanners {
		status, err := scanner.GetStatus(context.Background())
		if err != nil {
			status.Online = false
			status.LastError = err.Error()
		}
		statuses[id] = status
	}
	return statuses
}

// Close корректно останавливает все драйверы камер и ждет завершения горутин
func (manager *ScannerManager) Close() error {
	manager.lifecycle.Lock()
	defer manager.lifecycle.Unlock()
	manager.mu.RLock()
	sessions := make([]*scannerSession, 0, len(manager.scanners))
	for _, session := range manager.scanners {
		sessions = append(sessions, session)
	}
	manager.mu.RUnlock()

	var firstErr error
	for _, session := range sessions {
		if err := session.scanner.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, session := range sessions {
		<-session.done
	}
	if firstErr != nil {
		return fmt.Errorf("ошибка остановки сканеров: %w", firstErr)
	}
	return nil
}
