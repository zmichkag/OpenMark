package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strings"
	"testing"
)

type closeTrackedPrinter struct {
	core.Printer
	closed bool
}

func (p *closeTrackedPrinter) Close() error {
	p.closed = true
	return nil
}

func TestUnassignPrinterDisablesIt(t *testing.T) {
	store := storage.New(t.TempDir())
	defer store.Close()
	for _, line := range []models.LineConfig{
		{ID: 1, Name: "Line 1", IsActive: true},
		{ID: 2, Name: "Line 2", IsActive: true},
	} {
		if err := store.SaveLine(line); err != nil {
			t.Fatal(err)
		}
	}

	var printers []int
	for _, name := range []string{"Detach", "Keep"} {
		id, err := store.SavePrinter(models.PrinterConfig{
			Name: name, IP: "127.0.0.1", Port: 9100, DriverType: "videojet", IsActive: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		printers = append(printers, int(id))
		if err := store.AssignPrinterToLine(1, int(id), "PRIMARY"); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.AssignPrinterToLine(2, printers[0], "PRIMARY"); err != nil {
		t.Fatal(err)
	}

	manager := core.NewPrinterManager()
	driver := &closeTrackedPrinter{}
	manager.AddPrinter(models.PrinterConfig{ID: printers[0], IsActive: true}, driver)
	router := NewServer(store, manager, nil, nil, false, nil, nil, nil).InitRoutes()
	for _, tt := range []struct {
		printerID string
		status    int
	}{
		{"", http.StatusBadRequest},
		{fmt.Sprint(printers[0]), http.StatusNoContent},
		{fmt.Sprint(printers[0]), http.StatusNoContent},
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/api/assignments?printer_id="+tt.printerID, nil))
		if rec.Code != tt.status {
			t.Fatalf("DELETE for %q = %d, want %d", tt.printerID, rec.Code, tt.status)
		}
	}

	assignments, err := store.GetPrinterLineMap()
	if err != nil || len(assignments) != 1 || assignments[printers[1]] != 1 {
		t.Fatalf("assignments = %v, error = %v", assignments, err)
	}
	configs, err := store.GetAllPrinters()
	if err != nil || len(configs) != 2 {
		t.Fatalf("printers = %v, error = %v", configs, err)
	}
	for _, cfg := range configs {
		if cfg.IsActive != (cfg.ID == printers[1]) {
			t.Fatalf("unexpected activity for printer %d: %t", cfg.ID, cfg.IsActive)
		}
	}
	if manager.GetPrinter(printers[0]) != nil || !driver.closed {
		t.Fatal("unassigned printer driver was not closed and removed")
	}

	// The settings form edits the configuration and unassigns in one request.
	driver = &closeTrackedPrinter{}
	manager.AddPrinter(models.PrinterConfig{ID: printers[1], IsActive: true}, driver)
	body := fmt.Sprintf(`{"id":%d,"name":"Renamed","ip":"localhost","port":9100,
		"driver_type":"videojet","is_active":true,"unassign":true}`, printers[1])
	save := httptest.NewRecorder()
	router.ServeHTTP(save, httptest.NewRequest(http.MethodPost, "/api/printers/add", strings.NewReader(body)))
	if save.Code != http.StatusOK {
		t.Fatalf("save status %d, response %s", save.Code, save.Body)
	}
	assignments, err = store.GetPrinterLineMap()
	if err != nil || len(assignments) != 0 {
		t.Fatalf("assignments after save = %v, error = %v", assignments, err)
	}
	configs, err = store.GetAllPrinters()
	if err != nil || len(configs) != 2 {
		t.Fatalf("printers after save = %v, error = %v", configs, err)
	}
	for _, cfg := range configs {
		if cfg.IsActive || (cfg.ID == printers[1] && cfg.Name != "Renamed") {
			t.Fatalf("unexpected printer after save: %+v", cfg)
		}
	}
	if manager.GetPrinter(printers[1]) != nil || !driver.closed {
		t.Fatal("driver was not closed and removed after save")
	}
}
