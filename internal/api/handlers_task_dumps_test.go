package api

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTaskDumps(t *testing.T) {
	for _, mode := range []storage.StorageMode{storage.StorageModeSharded, storage.StorageModeMonolith} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			store := storage.New(dir, mode)
			defer store.Close()

			taskID, err := store.CreateTask(1, "", "", "", "")
			if err != nil {
				t.Fatal(err)
			}
			emptyTaskID, err := store.CreateTask(2, "", "", "", "")
			if err != nil {
				t.Fatal(err)
			}
			unknownTaskID := emptyTaskID + 1

			now := time.Now()
			var wantCodes []string
			if mode == storage.StorageModeSharded {
				month := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
				for _, offset := range []int{-2, -1} {
					archiveMonth := month.AddDate(0, offset, 0)
					code := archiveMonth.Format("2006-01")
					seedTaskDumpArchive(t, dir, archiveMonth, taskID, code)
					wantCodes = append(wantCodes, code)
				}
			}
			if err := store.AppendTaskCodes(int(taskID), []models.InboundCodeItem{{Code: "current"}}); err != nil {
				t.Fatal(err)
			}
			scanner := models.ScannerConfig{ID: 1, LineID: 1}
			if _, _, err := store.RecordStreamRead(scanner, int(taskID), "current", nil, now); err != nil {
				t.Fatal(err)
			}
			wantCodes = append(wantCodes, "current")

			router := NewServer(store, nil, nil, nil, false, nil, nil, nil).InitRoutes()
			for _, endpoint := range []string{"task_codes", "task_codes_scan"} {
				t.Run(endpoint, func(t *testing.T) {
					request := func(taskID int64, wantStatus int) *httptest.ResponseRecorder {
						t.Helper()
						path := fmt.Sprintf("/api/%s/%d", endpoint, taskID)
						res := httptest.NewRecorder()
						router.ServeHTTP(res, httptest.NewRequest(http.MethodGet, path, nil))
						if res.Code != wantStatus {
							t.Fatalf("GET %s: status = %d, want %d, body = %s", path, res.Code, wantStatus, res.Body)
						}
						return res
					}

					res := request(taskID, http.StatusOK)
					var rows []struct {
						TaskID int64  `json:"task_id"`
						Code   string `json:"code"`
					}
					if err := json.NewDecoder(res.Body).Decode(&rows); err != nil {
						t.Fatal(err)
					}
					var codes []string
					for _, row := range rows {
						if row.TaskID != taskID {
							t.Fatalf("row task_id = %d, want %d", row.TaskID, taskID)
						}
						codes = append(codes, row.Code)
					}
					if !slices.Equal(codes, wantCodes) {
						t.Fatalf("codes = %v, want %v", codes, wantCodes)
					}
					if body := strings.TrimSpace(request(emptyTaskID, http.StatusOK).Body.String()); body != "[]" {
						t.Fatalf("empty body = %s, want []", body)
					}
					request(unknownTaskID, http.StatusNotFound)
				})
			}
		})
	}
}

func seedTaskDumpArchive(t *testing.T, dir string, month time.Time, taskID int64, code string) {
	t.Helper()
	path := filepath.Join(dir, "codes_"+month.Format("2006_01")+".db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := storage.MigrateCodesShard(db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO task_codes (task_id, code) VALUES (?, ?)", taskID, code); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO scanner_reads (scanner_id, line_id, task_id, code) VALUES (1, 1, ?, ?)", taskID, code); err != nil {
		t.Fatal(err)
	}
}
