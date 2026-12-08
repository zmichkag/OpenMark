package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strings"
	"testing"
	"time"
)

type settingsRequest struct {
	method, path, body string
}

func (request settingsRequest) run(router http.Handler) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(request.method, request.path, strings.NewReader(request.body)))
	return response
}

type settingsCamera struct {
	core.Scanner
	events chan core.ScanEvent
	closed bool
}

func (camera *settingsCamera) Events() <-chan core.ScanEvent { return camera.events }

func (camera *settingsCamera) Close() error {
	camera.closed = true
	close(camera.events)
	return nil
}

type settingsFixture struct {
	store   *storage.Store
	router  http.Handler
	server  *Server
	printer *closeTrackedPrinter
	camera  *settingsCamera
}

func newSettingsFixture(t *testing.T) settingsFixture {
	t.Helper()
	store := storage.New(t.TempDir())
	t.Cleanup(func() { _ = store.Close() })
	for _, line := range []models.LineConfig{
		{ID: 1, Name: "Source", IsActive: true},
		{ID: 2, Name: "Target", IsActive: true},
	} {
		if err := store.SaveLine(line); err != nil {
			t.Fatal(err)
		}
	}
	printer := models.PrinterConfig{ID: 1, Name: "Printer", DriverType: "videojet", IP: "localhost", Port: 9100, IsActive: true}
	if _, err := store.SavePrinter(printer); err != nil {
		t.Fatal(err)
	}
	if err := store.AssignPrinterToLine(1, printer.ID, "PRIMARY"); err != nil {
		t.Fatal(err)
	}
	scanner := models.ScannerConfig{LineID: 1, Name: "Scanner", DriverType: "tcp_camera", Address: "localhost",
		Role: models.ScannerRoleAuditCheck, IsActive: true}
	id, err := store.SaveLineScanner(scanner)
	if err != nil {
		t.Fatal(err)
	}
	scanner.ID = int(id)
	printerMgr := core.NewPrinterManager()
	scannerMgr := core.NewScannerManager(store)
	t.Cleanup(func() { _ = scannerMgr.Close() })
	printerDriver := &closeTrackedPrinter{}
	scannerDriver := &settingsCamera{events: make(chan core.ScanEvent)}
	printerMgr.AddPrinter(printer, printerDriver)
	scannerMgr.AddScanner(scanner, func() core.Scanner { return scannerDriver })

	taskProcessor := &core.TaskProcessor{Store: store, Manager: printerMgr}
	server := NewServer(store, printerMgr, scannerMgr, taskProcessor, false, nil, nil, nil)
	return settingsFixture{store, server.InitRoutes(), server, printerDriver, scannerDriver}
}

func (f settingsFixture) task(t *testing.T, lineID int, state models.TaskState) int {
	t.Helper()
	id, err := f.store.CreateTask(lineID, "template", "", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.store.SetTaskStatus(int(id), state); err != nil {
		t.Fatal(err)
	}
	return int(id)
}

func assertSettingsConflict(t *testing.T, response *httptest.ResponseRecorder, lineID, taskID int) {
	t.Helper()
	var result struct {
		LineID int    `json:"line_id"`
		TaskID int    `json:"task_id"`
		Error  string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil ||
		response.Code != http.StatusConflict || result.LineID != lineID || result.TaskID != taskID || result.Error == "" {
		t.Fatalf("want 409 for line %d, task %d, got %d: %s (%v)", lineID, taskID, response.Code, response.Body, err)
	}
}

func TestBusyLineRejectsWorkingSettings(t *testing.T) {
	inventory := settingsRequest{http.MethodGet, "/api/settings/equipment", ""}
	for _, state := range []models.TaskState{models.TaskStateInitializing, models.TaskStateActive} {
		for _, busyLine := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/line%d", state, busyLine), func(t *testing.T) {
				f := newSettingsFixture(t)
				f.task(t, busyLine, models.TaskStateCompleted)
				taskID := f.task(t, busyLine, state)
				before := inventory.run(f.router).Body.String()
				for _, request := range []settingsRequest{
					{http.MethodPost, "/api/assignments", `{"printer_id":1,"line_id":2,"role":"PRIMARY"}`},
					{http.MethodPost, "/api/printers/add", `{"id":1,"line_id":2,"name":"Move","ip":"localhost","port":9100,"driver_type":"videojet"}`},
					{http.MethodPost, "/api/scanners", `{"id":1,"line_id":2,"name":"Move","address":"localhost","driver_type":"tcp_camera","role":"AUDIT_CHECK"}`},
				} {
					assertSettingsConflict(t, request.run(f.router), busyLine, taskID)
				}
				if busyLine == 1 {
					for _, request := range []settingsRequest{
						{http.MethodPost, "/api/lines", `{"id":1,"name":"Source","is_active":false}`},
						{http.MethodPost, "/api/printers/add", `{"id":1,"name":"Disable","is_active":false,"ip":"localhost","port":9100,"driver_type":"videojet"}`},
						{http.MethodPost, "/api/printers/add", `{"id":1,"unassign":true,"name":"Printer","ip":"localhost","port":9100,"driver_type":"videojet","is_active":true}`},
						{http.MethodDelete, "/api/assignments?printer_id=1", ""},
						{http.MethodPost, "/api/scanners", `{"id":1,"line_id":1,"name":"Disable","address":"localhost","driver_type":"tcp_camera","role":"AUDIT_CHECK","is_active":false}`},
						{http.MethodPost, "/api/scanners", `{"id":1,"line_id":0,"name":"Unassign","address":"localhost","driver_type":"tcp_camera","role":"AUDIT_CHECK","is_active":false}`},
					} {
						assertSettingsConflict(t, request.run(f.router), busyLine, taskID)
					}
				} else {
					for _, request := range []settingsRequest{
						{http.MethodPost, "/api/printers/add", `{"line_id":2,"name":"New","ip":"localhost","port":9100,"driver_type":"videojet","is_active":true}`},
						{http.MethodPost, "/api/scanners", `{"line_id":2,"name":"New","address":"localhost","driver_type":"tcp_camera","role":"AUDIT_CHECK","is_active":true}`},
					} {
						assertSettingsConflict(t, request.run(f.router), busyLine, taskID)
					}
				}
				if after := inventory.run(f.router).Body.String(); before != after {
					t.Fatalf("configuration changed on conflict: before %s, after %s", before, after)
				}
				if f.printer.closed || f.camera.closed || f.server.manager.GetPrinter(1) != f.printer {
					t.Fatal("a driver was changed on conflict")
				}
				// Явно переданный текущий флаг и отсутствие флага оба разрешают правку метаданных.
				for _, field := range []string{"", `,"is_active":true`} {
					body := fmt.Sprintf(`{"id":%d,"name":"Renamed","description":"New description"%s}`, busyLine, field)
					response := (settingsRequest{http.MethodPost, "/api/lines", body}).run(f.router)
					if response.Code != http.StatusOK {
						t.Fatalf("save metadata on busy line: %d %s", response.Code, response.Body)
					}
				}
				lines, err := f.store.GetLineConfigs()
				if err != nil {
					t.Fatal(err)
				}
				for _, line := range lines {
					if line.ID == busyLine && (!line.IsActive || line.Name != "Renamed" || line.Description != "New description") {
						t.Fatalf("metadata not saved or activity changed: %+v", line)
					}
				}
			})
		}
	}
}

func TestIdleLineAllowsWorkingSettings(t *testing.T) {
	for _, state := range []models.TaskState{"", models.TaskStateStopped, models.TaskStateFailed, models.TaskStateCompleted} {
		t.Run("state="+string(state), func(t *testing.T) {
			f := newSettingsFixture(t)
			if state != "" {
				f.task(t, 1, state)
				f.task(t, 2, state)
			}
			for _, request := range []settingsRequest{
				{http.MethodPost, "/api/lines", `{"id":1,"name":"Source","is_active":false}`},
				{http.MethodPost, "/api/printers/add", `{"id":1,"name":"Moved printer","line_id":2,"role":"SECONDARY","ip":"localhost","port":9100,"driver_type":"videojet","is_active":true}`},
				{http.MethodPost, "/api/scanners", `{"id":1,"name":"Moved scanner","line_id":2,"address":"localhost","driver_type":"tcp_camera","role":"AUDIT_CHECK","is_active":false}`},
			} {
				if response := request.run(f.router); response.Code != http.StatusOK {
					t.Fatalf("%s %s: %d %s", request.method, request.path, response.Code, response.Body)
				}
			}
			lineIDs, err := f.store.GetPrinterLineIDs(1)
			if err != nil || len(lineIDs) != 1 || lineIDs[0] != 2 {
				t.Fatalf("printer lines after move = %v, error %v", lineIDs, err)
			}
			lineID, err := f.store.GetScannerLineID(1)
			if err != nil || lineID != 2 || !f.camera.closed {
				t.Fatalf("scanner line %d, driver closed %t, error %v", lineID, f.camera.closed, err)
			}
			active, err := f.store.GetLineActivity(1)
			if err != nil || active {
				t.Fatalf("line active = %t, error = %v", active, err)
			}
			for _, tt := range []struct {
				request settingsRequest
				status  int
			}{
				{settingsRequest{http.MethodDelete, "/api/assignments?printer_id=1", ""}, http.StatusNoContent},
				{settingsRequest{http.MethodPost, "/api/assignments", `{"printer_id":1,"line_id":1,"role":"PRIMARY"}`}, http.StatusOK},
				{settingsRequest{http.MethodPost, "/api/printers/add", `{"id":1,"unassign":true,"name":"Free","ip":"localhost","port":9100,"driver_type":"videojet"}`}, http.StatusOK},
			} {
				if response := tt.request.run(f.router); response.Code != tt.status {
					t.Fatalf("%s %s: %d %s", tt.request.method, tt.request.path, response.Code, response.Body)
				}
			}
			ids, err := f.store.GetPrinterLineIDs(1)
			if err != nil || len(ids) != 0 {
				t.Fatalf("printer lines after unassign = %v, error %v", ids, err)
			}
		})
	}
}

func TestNegativePrinterIDRejectedWithoutChanges(t *testing.T) {
	for _, existing := range []bool{false, true} {
		for _, state := range []models.TaskState{"", models.TaskStateInitializing, models.TaskStateActive} {
			t.Run(fmt.Sprintf("existing=%t/state=%s", existing, state), func(t *testing.T) {
				f := newSettingsFixture(t)
				driver := &closeTrackedPrinter{}
				if existing {
					cfg := models.PrinterConfig{ID: -1, Name: "Legacy", DriverType: "videojet", IP: "localhost", Port: 9100, IsActive: true}
					if _, err := f.store.SavePrinter(cfg); err != nil {
						t.Fatal(err)
					}
					if err := f.store.AssignPrinterToLine(1, cfg.ID, "PRIMARY"); err != nil {
						t.Fatal(err)
					}
					f.server.manager.AddPrinter(cfg, driver)
				}
				if state != "" {
					f.task(t, 1, state)
				}
				inventory := settingsRequest{http.MethodGet, "/api/settings/equipment", ""}
				before := inventory.run(f.router).Body.String()
				for _, assignment := range []string{"", `,"line_id":1`, `,"line_id":2`, `,"unassign":true`} {
					body := `{"id":-1,"name":"Changed","ip":"localhost","port":9101,"driver_type":"videojet","is_active":false` + assignment + `}`
					response := (settingsRequest{http.MethodPost, "/api/printers/add", body}).run(f.router)
					if response.Code != http.StatusBadRequest {
						t.Fatalf("negative printer ID: %d %s", response.Code, response.Body)
					}
				}
				if after := inventory.run(f.router).Body.String(); before != after {
					t.Fatalf("configuration changed after invalid ID: before %s, after %s", before, after)
				}
				if driver.closed || (existing && f.server.manager.GetPrinter(-1) != driver) ||
					(!existing && f.server.manager.GetPrinter(-1) != nil) {
					t.Fatal("driver changed after invalid ID")
				}
			})
		}
	}
}

func TestBusyLineGuardChecksLegacyNegativePrinterID(t *testing.T) {
	for _, state := range []models.TaskState{models.TaskStateInitializing, models.TaskStateActive} {
		t.Run(string(state), func(t *testing.T) {
			f := newSettingsFixture(t)
			if _, err := f.store.SavePrinter(models.PrinterConfig{ID: -1, Name: "Legacy"}); err != nil {
				t.Fatal(err)
			}
			if err := f.store.AssignPrinterToLine(1, -1, "PRIMARY"); err != nil {
				t.Fatal(err)
			}
			taskID := f.task(t, 1, state)
			response := httptest.NewRecorder()
			f.server.lineSettingsMu.Lock()
			allowed := f.server.requireIdlePrinterLines(response, -1, 0)
			f.server.lineSettingsMu.Unlock()
			if allowed {
				t.Fatal("busy source line ignored for a legacy negative printer ID")
			}
			assertSettingsConflict(t, response, 1, taskID)
		})
	}
}

type preparingPrinter struct {
	core.Printer
	ready, release chan struct{}
}

func (p *preparingPrinter) GetStatus() (string, error) {
	close(p.ready)
	<-p.release
	return "OK", nil
}

func (p *preparingPrinter) ClearQueue() error                              { return nil }
func (p *preparingPrinter) SelectTemplate(string, map[string]string) error { return nil }
func (p *preparingPrinter) GetTotalPrints() (int64, error)                 { return 0, nil }

func TestTaskStartReservesLineBeforePreparingPrinter(t *testing.T) {
	f := newSettingsFixture(t)
	printer := &preparingPrinter{ready: make(chan struct{}), release: make(chan struct{})}
	f.server.manager.AddPrinter(models.PrinterConfig{ID: 1, IsActive: true}, printer)
	defer close(printer.release)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		start <- (settingsRequest{http.MethodPost, "/api/task/create?line_id=1", `{"template_name":"Test"}`}).run(f.router)
	}()
	select {
	case <-printer.ready:
	case response := <-start:
		t.Fatalf("start returned before printer preparation: %d %s", response.Code, response.Body)
	case <-ctx.Done():
		t.Fatal("task creation did not reach printer preparation")
	}

	taskID, err := f.store.GetActiveTaskByLine(1)
	if err != nil || taskID == 0 {
		t.Fatalf("ready task ID = %d, error = %v", taskID, err)
	}
	status, err := f.store.GetTaskStatus(taskID)
	if err != nil || status != string(models.TaskStateInitializing) {
		t.Fatalf("task status = %q, error = %v", status, err)
	}
	edit := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		edit <- (settingsRequest{http.MethodDelete, "/api/assignments?printer_id=1", ""}).run(f.router)
	}()
	select {
	case response := <-edit:
		assertSettingsConflict(t, response, 1, taskID)
	case <-ctx.Done():
		t.Fatal("settings request waited for hardware instead of reporting that the line is busy")
	}
	if f.server.manager.GetPrinter(1) != printer {
		t.Fatal("printer removed while task starts")
	}
	printer.release <- struct{}{}
	select {
	case response := <-start:
		if response.Code != http.StatusOK {
			t.Fatalf("start: %d %s", response.Code, response.Body)
		}
	case <-ctx.Done():
		t.Fatal("task start did not finish")
	}
}

type shuttingDownPrinter struct {
	core.Printer
	closing, release chan struct{}
}

func (p *shuttingDownPrinter) Close() error {
	close(p.closing)
	<-p.release
	return nil
}

func TestPrinterSettingsHoldGateUntilDriverIsRemoved(t *testing.T) {
	f := newSettingsFixture(t)
	printer := &shuttingDownPrinter{closing: make(chan struct{}), release: make(chan struct{}, 1)}
	f.server.manager.AddPrinter(models.PrinterConfig{ID: 1, IsActive: true}, printer)
	defer close(printer.release)

	timeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	edit := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		edit <- (settingsRequest{http.MethodDelete, "/api/assignments?printer_id=1", ""}).run(f.router)
	}()
	select {
	case <-printer.closing:
	case <-timeout.Done():
		t.Fatal("settings request did not reach driver shutdown")
	}
	if f.server.lineSettingsMu.TryLock() {
		f.server.lineSettingsMu.Unlock()
		t.Fatal("task creation/activation can pass while equipment settings are being applied")
	}
	start := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		start <- (settingsRequest{http.MethodPost, "/api/task/create?line_id=1", `{"template_name":"Test"}`}).run(f.router)
	}()
	printer.release <- struct{}{}
	select {
	case response := <-edit:
		if response.Code != http.StatusNoContent {
			t.Fatalf("unassign: %d %s", response.Code, response.Body)
		}
	case <-timeout.Done():
		t.Fatal("settings request did not finish")
	}
	select {
	case response := <-start:
		if response.Code != http.StatusNotFound {
			t.Fatalf("start should see the empty line after unassign: %d %s", response.Code, response.Body)
		}
	case <-timeout.Done():
		t.Fatal("task start did not finish")
	}
}
