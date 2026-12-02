package storage

import (
	"errors"
	"path/filepath"
	"rovnoMark/internal/models"
	"sync"
	"testing"
	"time"
)

func pauseTestStore(t *testing.T, mode StorageMode) (*Store, int) {
	t.Helper()
	s := New(t.TempDir(), mode)
	t.Cleanup(func() { s.Close() })
	if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	lines, err := s.GetAllLines()
	if err != nil || len(lines) != 1 {
		t.Fatalf("lines=%v err=%v", lines, err)
	}
	if lines[0].PauseResumeEnabled {
		t.Fatal("pause enabled by default")
	}
	return s, lines[0].ID
}

func TestPauseStatesOccupyLineAndPreserveSettings(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeSharded, StorageModeMonolith} {
		t.Run(string(mode), func(t *testing.T) {
			s, line := pauseTestStore(t, mode)
			cfg := models.LineConfig{ID: line, Name: "Line", IsActive: true, PauseResumeEnabled: true}
			if err := s.SaveLine(cfg); err != nil {
				t.Fatal(err)
			}
			id, err := s.CreateTask(line, "label", "DATAMATRIX", "{}", "")
			if err != nil {
				t.Fatal(err)
			}
			for _, state := range []models.TaskState{models.TaskStateInitializing, models.TaskStateActive, models.TaskStatePausing, models.TaskStatePaused, models.TaskStateStopping} {
				if err := s.SetTaskStatus(int(id), state); err != nil {
					t.Fatal(err)
				}
				busy, err := s.GetActiveTaskByLine(line)
				if err != nil || busy != int(id) {
					t.Fatalf("busy=%d err=%v", busy, err)
				}
				if _, err := s.CreateTask(line, "other", "", "{}", ""); !errors.Is(err, ErrLineBusy) {
					t.Fatalf("create in %s: %v", state, err)
				}
				cfg.PauseResumeEnabled = false
				if err := s.SaveLine(cfg); !errors.Is(err, ErrLineBusy) {
					t.Fatalf("setting in %s: %v", state, err)
				}
				cfg.PauseResumeEnabled = true
				if err := s.SaveLine(cfg); err != nil {
					t.Fatal(err)
				}
				if err := s.SetResumeBlockReason(int(id), "unknown queue"); err != nil {
					t.Fatal(err)
				}
				tasks, err := s.GetActiveTasks(line, 0)
				if err != nil || len(tasks) != 1 || tasks[0]["resume_block_reason"] != "unknown queue" || tasks[0]["pause_resume_enabled"] != true {
					t.Fatalf("tasks=%v err=%v", tasks, err)
				}
				read, err := s.RecordScannerRead(models.ScannerConfig{LineID: line}, "code", nil, time.Now())
				if err != nil || read.TaskID == nil || *read.TaskID != int(id) {
					t.Fatalf("scan=%+v err=%v", read, err)
				}
			}
			if err := s.SetTaskStatus(int(id), models.TaskStateStopped); err != nil {
				t.Fatal(err)
			}
			if err := s.TransitionTaskStatus(int(id), models.TaskStatePaused, models.TaskStateActive); !errors.Is(err, ErrTaskStateConflict) {
				t.Fatalf("revived stopped task: %v", err)
			}
			cfg.PauseResumeEnabled = false
			if err := s.SaveLine(cfg); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPauseConcurrentCreateIsAtomicAcrossConnections(t *testing.T) {
	dir := t.TempDir()
	a := New(dir)
	defer a.Close()
	if err := a.SaveLine(models.LineConfig{Name: "Line", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	lines, _ := a.GetAllLines()
	b := New(dir)
	defer b.Close()
	results := make(chan error, 20)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			s := a
			if i%2 == 1 {
				s = b
			}
			_, err := s.CreateTask(lines[0].ID, "label", "", "{}", "")
			results <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, ErrLineBusy) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("created %d tasks", success)
	}
}

func TestPauseAttemptSurvivesStopAndRestart(t *testing.T) {
	for _, alternating := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "alternating"}[alternating], func(t *testing.T) {
			dir := t.TempDir()
			s := New(dir)
			defer func() { s.Close() }()
			if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true}); err != nil {
				t.Fatal(err)
			}
			lines, _ := s.GetAllLines()
			id, err := s.CreateTask(lines[0].ID, "label", "", "{}", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := s.AppendTaskCodes(int(id), []models.InboundCodeItem{{Code: "one", ExtID: "1"}, {Code: "two", ExtID: "3"}}); err != nil {
				t.Fatal(err)
			}
			fetch := func() ([]models.TaskCode, error) {
				if alternating {
					return s.FetchAndAssignCodesAlternating(int(id), 7, "ODD", 1)
				}
				return s.FetchAndAssignCodes(int(id), 7, 1)
			}
			codes, err := fetch()
			if err != nil || len(codes) != 1 {
				t.Fatalf("codes=%v err=%v", codes, err)
			}
			var attempted, state, status string
			if err := s.getCodesDB().QueryRow(`SELECT send_attempted_at,delivery_state,status FROM task_codes WHERE id=?`, codes[0].ID).Scan(&attempted, &state, &status); err != nil {
				t.Fatal(err)
			}
			if attempted == "" || state != "unknown" || status != "in_buffer" {
				t.Fatalf("attempt %s %s %s", attempted, state, status)
			}
			if err := s.RecordDeliveryResult(int(id), 7, codes, 1); err != nil {
				t.Fatal(err)
			}
			var printed int
			if err := s.getCodesDB().QueryRow(`SELECT COUNT(*) FROM task_codes WHERE status='printed'`).Scan(&printed); err != nil || printed != 0 {
				t.Fatalf("printed=%d err=%v", printed, err)
			}
			result, err := s.ReconcileAndFinalizeTaskCodes(int(id), 7, 0)
			if err != nil || result.ReturnedCodes != 0 {
				t.Fatalf("stop=%v err=%v", result, err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = New(dir)
			next, err := fetch()
			if err != nil || len(next) != 1 || next[0].Code != "two" || next[0].PrinterIndex != 2 {
				t.Fatalf("next=%v err=%v", next, err)
			}
			// Even an external/legacy status reset cannot erase delivery history.
			if _, err := s.getCodesDB().Exec(`UPDATE task_codes SET status='pending',printer_id=NULL WHERE id=?`, codes[0].ID); err != nil {
				t.Fatal(err)
			}
			remaining, err := fetch()
			if err != nil || len(remaining) != 0 {
				t.Fatalf("replayed=%v err=%v", remaining, err)
			}
		})
	}
}

func TestPauseRejectsWrongMonthShard(t *testing.T) {
	s, line := pauseTestStore(t, StorageModeSharded)
	id, err := s.CreateTask(line, "label", "", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE tasks SET codes_month='2000_01' WHERE id=?`, id); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendTaskCodes(int(id), []models.InboundCodeItem{{Code: "code"}}); !errors.Is(err, ErrTaskShardUnavailable) {
		t.Fatalf("append=%v", err)
	}
	if _, err := s.FetchAndAssignCodes(int(id), 1, 1); !errors.Is(err, ErrTaskShardUnavailable) {
		t.Fatalf("fetch=%v", err)
	}
}

func TestPauseMigrationUpgradesLegacyCodesAndMonolith(t *testing.T) {
	for _, monolith := range []bool{false, true} {
		t.Run(map[bool]string{false: "shard", true: "monolith"}[monolith], func(t *testing.T) {
			db, err := openSQLite(filepath.Join(t.TempDir(), "legacy.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if monolith {
				if err := MigrateMaster(db); err != nil {
					t.Fatal(err)
				}
			}
			_, err = db.Exec(`CREATE TABLE task_codes(id INTEGER PRIMARY KEY, task_id INTEGER,code TEXT,status TEXT,printer_id INTEGER,printer_index INTEGER,weight TEXT);
			CREATE TABLE scanner_reads(id INTEGER PRIMARY KEY);
			INSERT INTO task_codes(id,status) VALUES(1,'in_buffer'),(2,'printed'),(3,'pending');`)
			if err != nil {
				t.Fatal(err)
			}
			if !monolith {
				if _, err := db.Exec(`PRAGMA user_version=3`); err != nil {
					t.Fatal(err)
				}
			}
			if err := MigrateCodesShard(db); err != nil {
				t.Fatal(err)
			}
			if err := MigrateCodesShard(db); err != nil {
				t.Fatal(err)
			}
			var attempts int
			if err := db.QueryRow(`SELECT COUNT(*) FROM task_codes WHERE send_attempted_at IS NOT NULL`).Scan(&attempts); err != nil || attempts != 2 {
				t.Fatalf("attempts=%d err=%v", attempts, err)
			}
			var version int
			if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
				t.Fatal(err)
			}
			want := TargetCodesSchemaVersion
			if monolith {
				want = TargetMasterSchemaVersion
			}
			if version != want {
				t.Fatalf("version=%d want=%d", version, want)
			}
		})
	}
}

func TestPauseMasterMigrationFromV6(t *testing.T) {
	db, err := openSQLite(filepath.Join(t.TempDir(), "master.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := MigrateMaster(db); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`ALTER TABLE lines DROP COLUMN pause_resume_enabled;
	 ALTER TABLE tasks DROP COLUMN resume_block_reason;
	 ALTER TABLE tasks DROP COLUMN codes_month;
	 DROP INDEX idx_tasks_busy_line;
	 INSERT INTO lines(id,name) VALUES(1,'Legacy');
	 INSERT INTO tasks(id,line_id,status,created_at) VALUES(1,1,'active','2026-11-30 12:00:00');
	 PRAGMA user_version=6;`)
	if err != nil {
		t.Fatal(err)
	}
	if err := MigrateMaster(db); err != nil {
		t.Fatal(err)
	}
	if err := MigrateMaster(db); err != nil {
		t.Fatal(err)
	}
	var enabled bool
	var reason, month string
	if err := db.QueryRow(`SELECT l.pause_resume_enabled,t.resume_block_reason,t.codes_month FROM tasks t JOIN lines l ON l.id=t.line_id WHERE t.id=1`).Scan(&enabled, &reason, &month); err != nil {
		t.Fatal(err)
	}
	if enabled || reason != "" || month != "2026_11" {
		t.Fatalf("migration enabled=%v reason=%q month=%q", enabled, reason, month)
	}
	var syncMode int
	if err := db.QueryRow(`PRAGMA synchronous`).Scan(&syncMode); err != nil || syncMode != 2 {
		t.Fatalf("synchronous=%d err=%v", syncMode, err)
	}
}

func TestPauseUnknownAttemptIsNotReplayedAfterRestart(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	lines, _ := s.GetAllLines()
	id, err := s.CreateTask(lines[0].ID, "label", "", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AppendTaskCodes(int(id), []models.InboundCodeItem{{Code: "uncertain"}, {Code: "unsent"}}); err != nil {
		t.Fatal(err)
	}
	first, err := s.FetchAndAssignCodes(int(id), 1, 1)
	if err != nil || len(first) != 1 {
		t.Fatalf("first=%v %v", first, err)
	}
	// Simulate process exit after reserving, before any driver result is known.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = New(dir)
	defer s.Close()
	next, err := s.FetchAndAssignCodes(int(id), 1, 10)
	if err != nil || len(next) != 1 || next[0].Code != "unsent" || next[0].PrinterIndex != 2 {
		t.Fatalf("next=%v %v", next, err)
	}
	var state string
	if err := s.getCodesDB().QueryRow(`SELECT delivery_state FROM task_codes WHERE id=?`, first[0].ID).Scan(&state); err != nil || state != "unknown" {
		t.Fatalf("state=%s err=%v", state, err)
	}
}
