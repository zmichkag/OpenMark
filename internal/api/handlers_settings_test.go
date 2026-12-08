package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"testing"
)

func TestSettingsEquipmentIncludesInactiveDevicesAndLines(t *testing.T) {
	store := storage.New(t.TempDir())
	defer store.Close()
	for _, line := range []models.LineConfig{
		{ID: 1, Name: "Active line", IsActive: true},
		{ID: 2, Name: "Inactive line"},
	} {
		if err := store.SaveLine(line); err != nil {
			t.Fatal(err)
		}
	}

	for _, name := range []string{"Assigned printer", "Free printer"} {
		id, err := store.SavePrinter(models.PrinterConfig{
			Name: name, IP: "localhost", Port: 9100, DriverType: "videojet",
		})
		if err != nil {
			t.Fatal(err)
		}
		if name == "Assigned printer" {
			if err := store.AssignPrinterToLine(2, int(id), "PRIMARY"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := store.SaveLineScanner(models.ScannerConfig{
		LineID: 2, Name: "Inactive camera", DriverType: "tcp_camera", Address: "localhost",
		Role: models.ScannerRoleAuditCheck,
	}); err != nil {
		t.Fatal(err)
	}

	router := NewServer(store, core.NewPrinterManager(), nil, nil, false, nil, nil, nil).InitRoutes()
	settings := httptest.NewRecorder()
	router.ServeHTTP(settings, httptest.NewRequest(http.MethodGet, "/api/settings/equipment", nil))
	var equipment struct {
		Lines    []models.LineConfig
		Printers []models.PrinterConfig
		Scanners []models.ScannerConfig

		Assignments []struct {
			LineID    int `json:"line_id"`
			PrinterID int `json:"printer_id"`
		}
	}
	if err := json.Unmarshal(settings.Body.Bytes(), &equipment); err != nil || settings.Code != http.StatusOK {
		t.Fatalf("settings status %d, response %s, error %v", settings.Code, settings.Body, err)
	}
	if len(equipment.Lines) != 2 || equipment.Lines[1].ID != 2 || equipment.Lines[1].IsActive {
		t.Fatalf("lines = %+v", equipment.Lines)
	}
	if len(equipment.Printers) != 2 || equipment.Printers[0].IsActive || equipment.Printers[1].IsActive {
		t.Fatalf("printers = %+v", equipment.Printers)
	}
	if len(equipment.Scanners) != 1 || equipment.Scanners[0].IsActive || equipment.Scanners[0].LineID != 2 {
		t.Fatalf("scanners = %+v", equipment.Scanners)
	}
	if len(equipment.Assignments) != 1 || equipment.Assignments[0].LineID != 2 {
		t.Fatalf("assignments = %+v", equipment.Assignments)
	}

	dashboard := httptest.NewRecorder()
	router.ServeHTTP(dashboard, httptest.NewRequest(http.MethodGet, "/api/printers", nil))
	var live struct {
		Lines []struct {
			models.LineConfig
			Printers []models.PrinterConfig
			Scanners []models.ScannerConfig
		}
		AllPrinters []models.PrinterConfig `json:"all_printers"`
	}
	if err := json.Unmarshal(dashboard.Body.Bytes(), &live); err != nil || dashboard.Code != http.StatusOK ||
		len(live.Lines) != 1 || live.Lines[0].ID != 1 || len(live.Lines[0].Scanners) != 0 ||
		len(live.Lines[0].Printers) != 0 || len(live.AllPrinters) != 0 {
		t.Fatalf("dashboard status %d, response %s, error %v", dashboard.Code, dashboard.Body, err)
	}
}
