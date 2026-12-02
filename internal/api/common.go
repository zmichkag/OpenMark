package api

import (
	"encoding/json"
	"io/fs"
	"net/http"
	"rovnoMark/internal/core"
	"rovnoMark/internal/storage"
	"sync"
)

type Server struct {
	store         *storage.Store
	manager       *core.PrinterManager
	scannerMgr    *core.ScannerManager // Добавлено поле
	taskProcessor *core.TaskProcessor
	validateGS1   bool
	processorMu   sync.Mutex

	uiFS    fs.FS
	ui2FS   fs.FS
	uiOkkFS fs.FS
}

func (s *Server) processor() *core.TaskProcessor {
	s.processorMu.Lock()
	defer s.processorMu.Unlock()
	if s.taskProcessor == nil {
		s.taskProcessor = &core.TaskProcessor{Store: s.store, Manager: s.manager}
		if s.manager != nil {
			s.manager.SetFaultHandler(s.taskProcessor.PrinterFault)
		}
	}
	return s.taskProcessor
}

func NewServer(
	store *storage.Store,
	manager *core.PrinterManager,
	scannerMgr *core.ScannerManager, // Принимаем сканеры
	taskProcessor *core.TaskProcessor,
	validateGS1 bool,
	uiFS, ui2FS, uiOkkFS fs.FS,
) *Server {
	if manager != nil && taskProcessor != nil {
		manager.SetFaultHandler(taskProcessor.PrinterFault)
	}
	return &Server{
		store:         store,
		manager:       manager,
		scannerMgr:    scannerMgr,
		taskProcessor: taskProcessor,
		validateGS1:   validateGS1,
		uiFS:          uiFS,
		ui2FS:         ui2FS,
		uiOkkFS:       uiOkkFS,
	}
}

func sendJSON(w http.ResponseWriter, code int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}

func sendJSONError(w http.ResponseWriter, code int, msg string) {
	sendJSON(w, code, map[string]string{"error": msg})
}
