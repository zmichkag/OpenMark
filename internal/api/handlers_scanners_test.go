package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"testing"
	"time"
)

func TestScannersAPIStoresAndListsConfiguration(t *testing.T) {
	store := storage.New(filepath.Join(t.TempDir(), "scanner-api"))
	defer store.Close()

	if err := store.SaveLine(models.LineConfig{Name: "Line 1", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	lines, err := store.GetAllLines()
	if err != nil || len(lines) != 1 {
		t.Fatalf("GetAllLines() = %#v, %v", lines, err)
	}
	printerID, err := store.SavePrinter(models.PrinterConfig{
		Name: "Printer 1", IP: "10.0.0.10", Port: 9100, DriverType: "videojet", IsActive: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AssignPrinterToLine(lines[0].ID, int(printerID), "PRIMARY"); err != nil {
		t.Fatal(err)
	}
	targetID := int(printerID)
	payload, err := json.Marshal(models.ScannerConfig{
		LineID:         lines[0].ID,
		Name:           "Camera 1",
		DriverType:     "tcp_camera",
		Address:        "10.0.0.20",
		Port:           23,
		Role:           models.ScannerRoleInlineVerifier,
		TargetDeviceID: &targetID,
		SettingsJSON:   `{}`,
		IsActive:       true,
	})
	if err != nil {
		t.Fatal(err)
	}

	server := NewServer(store, core.NewPrinterManager(), core.NewScannerManager(store), nil, false, nil, nil, nil)
	router := server.InitRoutes()
	post := httptest.NewRequest(http.MethodPost, "/api/scanners", bytes.NewReader(payload))
	post.Header.Set("Content-Type", "application/json")
	postResponse := httptest.NewRecorder()
	router.ServeHTTP(postResponse, post)
	if postResponse.Code != http.StatusOK {
		t.Fatalf("POST /api/scanners status = %d, body = %s", postResponse.Code, postResponse.Body.String())
	}

	getResponse := httptest.NewRecorder()
	router.ServeHTTP(getResponse, httptest.NewRequest(http.MethodGet, "/api/scanners", nil))
	if getResponse.Code != http.StatusOK {
		t.Fatalf("GET /api/scanners status = %d, body = %s", getResponse.Code, getResponse.Body.String())
	}
	var scanners []models.ScannerConfig
	if err := json.NewDecoder(getResponse.Body).Decode(&scanners); err != nil {
		t.Fatal(err)
	}
	if len(scanners) != 1 || scanners[0].Name != "Camera 1" ||
		scanners[0].TargetDeviceID == nil || *scanners[0].TargetDeviceID != targetID {
		t.Fatalf("scanners = %#v", scanners)
	}

	printersResponse := httptest.NewRecorder()
	router.ServeHTTP(printersResponse, httptest.NewRequest(http.MethodGet, "/api/printers", nil))
	if printersResponse.Code != http.StatusOK {
		t.Fatalf("GET /api/printers status = %d, body = %s", printersResponse.Code, printersResponse.Body.String())
	}
	var dashboard struct {
		Lines []struct {
			Scanners []models.ScannerConfig `json:"scanners"`
		} `json:"lines"`
	}
	if err := json.NewDecoder(printersResponse.Body).Decode(&dashboard); err != nil {
		t.Fatal(err)
	}
	if len(dashboard.Lines) != 1 || len(dashboard.Lines[0].Scanners) != 1 ||
		dashboard.Lines[0].Scanners[0].Name != "Camera 1" {
		t.Fatalf("dashboard scanners = %#v", dashboard.Lines)
	}
}

func TestDuplicateScannerSettingsAndJournalAPI(t *testing.T) {
	store := storage.New(t.TempDir())
	defer store.Close()
	if err := store.SaveLine(models.LineConfig{Name: "Line 1", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	lines, err := store.GetAllLines()
	if err != nil || len(lines) != 1 {
		t.Fatalf("lines = %+v, error = %v", lines, err)
	}
	router := NewServer(store, nil, nil, nil, false, nil, nil, nil).InitRoutes()
	request := func(method, path string, body []byte) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(method, path, bytes.NewReader(body)))
		return rec
	}
	cfg := models.ScannerConfig{
		LineID: lines[0].ID, Name: "Camera", DriverType: "tcp_camera", Address: "localhost",
		Role: models.ScannerRoleAuditCheck,
	}
	for _, invalid := range []string{"0", "-1", "1.5", `"3"`, "null"} {
		cfg.SettingsJSON = `{"duplicate_min_noreads":` + invalid + `}`
		payload, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if rec := request(http.MethodPost, "/api/scanners", payload); rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid threshold %s: %d %s", invalid, rec.Code, rec.Body.String())
		}
	}
	cfg.SettingsJSON = `{"trigger_mode":"freerun","duplicate_detection_enabled":true,"duplicate_min_noreads":4}`
	payload, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rec := request(http.MethodPost, "/api/scanners", payload); rec.Code != http.StatusOK {
		t.Fatalf("save: %d %s", rec.Code, rec.Body.String())
	}
	var saved []models.ScannerConfig
	rec := request(http.MethodGet, "/api/scanners", nil)
	if err := json.Unmarshal(rec.Body.Bytes(), &saved); err != nil || len(saved) != 1 || saved[0].SettingsJSON != cfg.SettingsJSON {
		t.Fatalf("saved = %+v, error = %v", saved, err)
	}
	at := time.Now()
	event := models.DuplicateEvent{ID: "test", KI: "AbC", ScannerID: saved[0].ID, LineID: cfg.LineID, TaskID: 8,
		FirstReadAt: at, RepeatReadAt: at, MinNoReads: 4, NoReadCount: 4, Reason: models.DuplicateAfterNoReads}
	if err := store.RecordDuplicate(store.ActiveScannerShard(), event); err != nil {
		t.Fatal(err)
	}
	rec = request(http.MethodGet, "/api/scanners/duplicates?scanner_id=1&task_id=8&ki=AbC", nil)
	var journal storage.DuplicateJournal
	if err := json.Unmarshal(rec.Body.Bytes(), &journal); err != nil || rec.Code != http.StatusOK ||
		journal.Total == nil || *journal.Total != 1 || len(journal.Events) != 1 || journal.Events[0].Status != "suspected" {
		t.Fatalf("journal: %d %s (%v)", rec.Code, rec.Body.String(), err)
	}
	rec = request(http.MethodGet, "/api/scanners/duplicates?scanner_id=1&month=bad", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid month: %d %s", rec.Code, rec.Body.String())
	}
}
