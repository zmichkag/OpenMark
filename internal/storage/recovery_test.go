package storage

import (
	"errors"
	"rovnoMark/internal/models"
	"testing"
)

func TestRecoveryPersistsBlockAcrossDatabaseReopen(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeSharded, StorageModeMonolith} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			s := New(dir, mode)
			if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true}); err != nil {
				t.Fatal(err)
			}
			lines, _ := s.GetAllLines()
			id, err := s.CreateTask(lines[0].ID, "label", "DATAMATRIX", "{}", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := s.AppendTaskCodes(int(id), []models.InboundCodeItem{{Code: "unknown"}, {Code: "unsent"}}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.FetchAndAssignCodes(int(id), 1, 1); err != nil {
				t.Fatal(err)
			}
			if err := s.SetTaskStatus(int(id), models.TaskStateActive); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = New(dir, mode)
			if err := s.PrepareTaskRecovery(); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = New(dir, mode)
			defer s.Close()
			c, err := s.GetTaskControl(int(id))
			if err != nil || c.Status != models.TaskStatePaused || c.ResumeBlockReason == "" {
				t.Fatalf("control=%+v %v", c, err)
			}
			var status, state string
			if err := s.getCodesDB().QueryRow(`SELECT status,delivery_state FROM task_codes WHERE code='unknown'`).Scan(&status, &state); err != nil || status != "in_buffer" || state != "unknown" {
				t.Fatalf("attempt modified: %s %s %v", status, state, err)
			}
		})
	}
}

func TestRecoveryEquipmentChangesRejectedOnBusyLines(t *testing.T) {
	s, line := pauseTestStore(t, StorageModeSharded)
	cfg := models.PrinterConfig{Name: "Printer", DriverType: "videojet", IsActive: true}
	id, err := s.SavePrinter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ID = int(id)
	if err := s.AssignPrinterToLine(line, cfg.ID, "SINGLE"); err != nil {
		t.Fatal(err)
	}
	task, err := s.CreateTask(line, "label", "", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []models.TaskState{models.TaskStateInitializing, models.TaskStateActive, models.TaskStatePausing, models.TaskStatePaused, models.TaskStateStopping} {
		if err := s.SetTaskStatus(int(task), status); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SavePrinter(cfg); !errors.Is(err, ErrLineBusy) {
			t.Fatalf("printer update in %s: %v", status, err)
		}
		if err := s.AssignPrinterToLine(line, cfg.ID, "EVEN"); !errors.Is(err, ErrLineBusy) {
			t.Fatalf("assignment in %s: %v", status, err)
		}
	}
}
