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
	"strings"
	"testing"
	"time"
)

func TestScansFeed(t *testing.T) {
	dir := t.TempDir()
	store := storage.New(dir)
	defer store.Close()
	now := time.Now()
	current := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
	previous := current.AddDate(0, -1, 0).Format("2006_01")
	archive, err := sql.Open("sqlite", filepath.Join(dir, "codes_"+previous+".db"))
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := storage.MigrateCodesShard(archive); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Exec(`
		INSERT INTO scanner_reads (id, scanner_id, line_id, code)
		VALUES (10, 1, 1, 'already-exported'), (11, 1, 1, 'archive')`); err != nil {
		t.Fatal(err)
	}

	scanner := models.ScannerConfig{ID: 1, LineID: 1}
	taskID, err := store.CreateTask(scanner.LineID, "", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, read := range []struct {
		taskID int
		code   string
	}{{int(taskID), "assigned"}, {0, "unassigned"}} {
		if _, _, err := store.RecordStreamRead(scanner, read.taskID, read.code, nil, now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.RecordScannerNoRead(scanner, nil, now); err != nil {
		t.Fatal(err)
	}

	router := NewServer(store, nil, nil, nil, false, nil, nil, nil).InitRoutes()
	request := func(t *testing.T, query string) (storage.ScansFeed, string) {
		t.Helper()
		res := httptest.NewRecorder()
		router.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/v1/scansfeed"+query, nil))
		if res.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", res.Code, res.Body)
		}
		var feed storage.ScansFeed
		if err := json.Unmarshal(res.Body.Bytes(), &feed); err != nil {
			t.Fatal(err)
		}
		return feed, res.Body.String()
	}

	t.Run("crosses shards and resumes from last item", func(t *testing.T) {
		query := fmt.Sprintf("?after_shard=%s&after_id=10&limit=2", previous)
		feed, _ := request(t, query)
		if len(feed.Items) != 2 || !feed.HasMore {
			t.Fatalf("first page = %+v", feed)
		}
		if item := feed.Items[0]; item.Shard != previous || item.ID != 11 || item.Code != "archive" {
			t.Fatalf("archive item = %+v", item)
		}
		last := feed.Items[1]
		if last.Shard != current.Format("2006_01") || last.ID != 1 || last.Code != "assigned" ||
			last.TaskID == nil || *last.TaskID != int(taskID) {
			t.Fatalf("current item = %+v", last)
		}
		query = fmt.Sprintf("?after_shard=%s&after_id=%d&limit=1", last.Shard, last.ID)
		feed, _ = request(t, query)
		if len(feed.Items) != 1 || feed.HasMore || feed.Items[0].Code != "unassigned" || feed.Items[0].TaskID != nil {
			t.Fatalf("second page = %+v", feed)
		}
	})

	t.Run("repeating a position returns the same page", func(t *testing.T) {
		query := fmt.Sprintf("?after_shard=%s&after_id=10&limit=2", previous)
		_, first := request(t, query)
		_, second := request(t, query)
		if first != second {
			t.Fatalf("replayed page = %s, want %s", second, first)
		}
	})

	t.Run("empty at the end", func(t *testing.T) {
		_, body := request(t, "?after_id=2")
		if strings.TrimSpace(body) != `{"items":[],"has_more":false}` {
			t.Fatalf("empty response = %s", body)
		}
	})

	t.Run("defaults to the current shard and zero id", func(t *testing.T) {
		feed, _ := request(t, "")
		if len(feed.Items) != 2 || feed.HasMore || feed.Items[0].Code != "assigned" || feed.Items[1].Code != "unassigned" {
			t.Fatalf("default page = %+v", feed)
		}
	})

	t.Run("invalid parameters", func(t *testing.T) {
		for _, query := range []string{"?after_shard=2025_13", "?after_id=-1", "?limit=0", "?limit=501"} {
			res := httptest.NewRecorder()
			router.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/v1/scansfeed"+query, nil))
			if res.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400", query, res.Code)
			}
		}
	})
}

func TestScansFeedMonolith(t *testing.T) {
	store := storage.New(t.TempDir(), storage.StorageModeMonolith)
	defer store.Close()
	scanner := models.ScannerConfig{ID: 1, LineID: 1}
	if _, _, err := store.RecordStreamRead(scanner, 0, "code", nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	router := NewServer(store, nil, nil, nil, false, nil, nil, nil).InitRoutes()
	res := httptest.NewRecorder()
	router.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/v1/scansfeed?after_shard=rovnoMark.db", nil))
	var feed storage.ScansFeed
	if err := json.NewDecoder(res.Body).Decode(&feed); err != nil {
		t.Fatal(err)
	}
	if res.Code != http.StatusOK || len(feed.Items) != 1 || feed.Items[0].Shard != "rovnoMark.db" || feed.HasMore {
		t.Fatalf("status = %d, feed = %+v", res.Code, feed)
	}
}
