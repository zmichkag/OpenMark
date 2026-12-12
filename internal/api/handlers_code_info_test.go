package api

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
)

func TestCodeInfoV1AcrossShards(t *testing.T) {
	dir := t.TempDir()
	store := storage.New(dir)
	defer store.Close()
	now := time.Now()
	current := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
	previousShard := current.AddDate(0, -1, 0).Format("codes_2006_01.db")
	olderShard := current.AddDate(0, -2, 0).Format("codes_2006_01.db")
	const ki = "0104601234567890215A%_+&"
	const dm = ki + "<GS>93Ab'?"
	partial := "prefix" + dm
	taskID, err := store.CreateTask(1, "Template A", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AppendTaskCodes(int(taskID), []models.InboundCodeItem{
		{Code: dm}, {Code: partial}, {Code: strings.ToLower(dm)},
		{Code: strings.Replace(dm, "%_", "XY", 1)},
	}); err != nil {
		t.Fatal(err)
	}

	for _, shard := range []string{previousShard, olderShard} {
		db, err := sql.Open("sqlite", filepath.Join(dir, shard))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := storage.MigrateCodesShard(db); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("INSERT INTO task_codes(task_id, code) VALUES (?, ?)", taskID, dm); err != nil {
			t.Fatal(err)
		}
	}

	scanner := models.ScannerConfig{ID: 7, LineID: 1}
	first := now.UTC().Truncate(time.Second)
	if _, _, err := store.RecordStreamRead(scanner, int(taskID), ki, nil, first); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordDuplicate(previousShard, models.DuplicateEvent{
		ID: "repeat", KI: ki, ScannerID: scanner.ID, LineID: scanner.LineID, TaskID: int(taskID),
		FirstReadAt: first, RepeatReadAt: first.Add(time.Second),
		Reason: models.DuplicateAfterNoReads,
	}); err != nil {
		t.Fatal(err)
	}

	router := NewServer(store, nil, nil, nil, false, nil, nil, nil).InitRoutes()
	request := func(code, extra string, status int) storage.CodeInfo {
		t.Helper()
		return requestCodeInfo(t, router, url.Values{"dm": {code}}.Encode()+extra, status)
	}
	result := request("]d2"+strings.Replace(dm, "<GS>", "\x1d", 1), "", http.StatusOK)
	if result.Match != "exact" || result.DM != dm || result.Months != 2 || len(result.Shards) != 2 {
		t.Fatalf("unexpected result %+v", result)
	}
	if len(result.Tasks) != 3 || result.Tasks[0].Code != dm ||
		result.Tasks[1].Shard != previousShard || result.Tasks[1].Match != "exact" ||
		result.Tasks[2].Code != partial || result.Tasks[2].Match != "partial" ||
		result.Tasks[0].Task == nil || result.Tasks[0].Task.Template != "Template A" {
		t.Fatalf("unexpected tasks %+v", result.Tasks)
	}
	if result.Scans.Total != 1 || result.Scans.Aggregated ||
		len(result.Scans.Items) != 1 || result.Scans.Items[0].Match != "partial" {
		t.Fatalf("unexpected scans %+v", result.Scans)
	}
	if len(result.Duplicates) != 1 || result.Duplicates[0].ID != "repeat" || result.Duplicates[0].Match != "partial" {
		t.Fatalf("unexpected duplicates %+v", result.Duplicates)
	}
	if result := request(dm, "&months=3", http.StatusOK); len(result.Tasks) != 4 || result.Tasks[2].Shard != olderShard {
		t.Fatalf("unexpected extended search %+v", result.Tasks)
	}
	if result := request("%_+&", "", http.StatusOK); result.Match != "partial" || len(result.Tasks) != 4 {
		t.Fatalf("unexpected partial search %+v", result)
	}
	if result := request(strings.Replace(dm, "5A", "5a", 1), "", http.StatusNotFound); result.Match != "none" {
		t.Fatalf("unexpected case-insensitive match %+v", result)
	}

	for i := 1; i <= 4; i++ {
		if _, _, err := store.RecordStreamRead(scanner, int(taskID), dm, nil, first.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	scans := request(dm, "", http.StatusOK).Scans
	if scans.Aggregated || scans.Total != 5 || len(scans.Items) != 5 || len(scans.Groups) != 0 {
		t.Fatalf("expected five individual scans, got %+v", scans)
	}
	if _, _, err := store.RecordStreamRead(scanner, int(taskID), dm, nil, first.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	scans = request(dm, "", http.StatusOK).Scans
	if !scans.Aggregated || scans.Total != 6 || len(scans.Items) != 0 || len(scans.Groups) != 2 {
		t.Fatalf("unexpected aggregation %+v", scans)
	}
	group := scans.Groups[0]
	if group.Match != "exact" || group.Count != 5 || group.ScannerID != 7 ||
		!group.FirstReadAt.Equal(first.Add(time.Second)) || !group.LastReadAt.Equal(first.Add(5*time.Second)) {
		t.Fatalf("unexpected group %+v", group)
	}

	for _, query := range []string{"dm=", "dm=%ZZ", "dm=A&months=", "dm=A&months=0", "dm=A&months=-1", "dm=A&months=x"} {
		requestCodeInfo(t, router, query, http.StatusBadRequest)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/code/info?dm=A", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("unexpected POST result %d", rec.Code)
	}
}

func TestCodeInfoV1MonolithCalendarWindow(t *testing.T) {
	dir := t.TempDir()
	store := storage.New(dir, storage.StorageModeMonolith)
	defer store.Close()
	db, err := sql.Open("sqlite", filepath.Join(dir, "rovnoMark.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now()
	current := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
	cutoff := current.AddDate(0, -1, 0).UTC()
	for i, at := range []time.Time{cutoff.Add(-time.Second), cutoff} {
		taskID := i + 1
		if _, err := db.Exec("INSERT INTO tasks(id, created_at) VALUES (?, ?)", taskID, at); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("INSERT INTO task_codes(task_id, code) VALUES (?, 'AbC')", taskID); err != nil {
			t.Fatal(err)
		}
		scanner := models.ScannerConfig{ID: 1, LineID: 1}
		if _, _, err := store.RecordStreamRead(scanner, taskID, "AbC", nil, at); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordDuplicate("rovnoMark.db", models.DuplicateEvent{
			ID: fmt.Sprint(taskID), KI: "AbC", ScannerID: 1, LineID: 1, TaskID: taskID,
			FirstReadAt: at.Add(-time.Second), RepeatReadAt: at, Reason: models.DuplicateAfterNoReads,
		}); err != nil {
			t.Fatal(err)
		}
	}
	router := NewServer(store, nil, nil, nil, false, nil, nil, nil).InitRoutes()
	result := requestCodeInfo(t, router, "dm=AbC", http.StatusOK)
	if len(result.Tasks) != 1 || result.Tasks[0].TaskID != 2 || result.Scans.Total != 1 ||
		len(result.Duplicates) != 1 || result.Duplicates[0].TaskID != 2 {
		t.Fatalf("unexpected result at month boundary %+v", result)
	}
	result = requestCodeInfo(t, router, "dm=AbC&months=3", http.StatusOK)
	if len(result.Tasks) != 2 || result.Scans.Total != 2 || len(result.Duplicates) != 2 {
		t.Fatalf("extended monolith search did not return both months %+v", result)
	}
}

func requestCodeInfo(t *testing.T, handler http.Handler, query string, status int) storage.CodeInfo {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/code/info?"+query, nil))
	if rec.Code != status {
		t.Fatalf("status = %d, want %d, body = %s", rec.Code, status, rec.Body.String())
	}
	var result storage.CodeInfo
	if status != http.StatusBadRequest {
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
	}
	return result
}
