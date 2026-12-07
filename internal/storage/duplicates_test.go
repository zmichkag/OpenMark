package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"rovnoMark/internal/models"
	"testing"
	"time"
)

func TestDuplicateJournalAcrossShards(t *testing.T) {
	dir := t.TempDir()
	store := New(dir)
	defer store.Close()
	config := models.ScannerConfig{ID: 1, LineID: 2}
	oldMonth := time.Now().AddDate(0, 0, 1-time.Now().Day()).AddDate(0, -1, 0)
	oldFile := "codes_" + oldMonth.Format("2006_01") + ".db"
	oldDB, err := openSQLite(filepath.Join(dir, oldFile))
	if err != nil {
		t.Fatal(err)
	}
	defer oldDB.Close()
	if err := MigrateCodesShard(oldDB); err != nil {
		t.Fatal(err)
	}
	firstAt := oldMonth.UTC()
	first, err := recordScannerRead(oldDB, config, 3, "full code", nil, firstAt)
	if err != nil {
		t.Fatal(err)
	}
	event := models.DuplicateEvent{ID: "repeat-1", KI: "01AbC", ScannerID: 1, LineID: 2, TaskID: 3,
		FirstReadAt: firstAt, RepeatReadAt: time.Now(), Reason: models.DuplicateAfterNoReads,
		MinNoReads: 3, NoReadCount: 3, FirstShard: oldFile, FirstReadID: first.ID}
	shard := store.ActiveScannerShard()
	for range 2 {
		if err := store.RecordDuplicate(shard, event); err != nil {
			t.Fatal(err)
		}
	}
	journal, err := store.GetDuplicateJournal(context.Background(), DuplicateFilter{ScannerID: 1, TaskID: 3, KI: event.KI})
	if err != nil || journal.Total == nil || *journal.Total != 1 || len(journal.Events) != 1 {
		t.Fatalf("journal = %+v, error = %v", journal, err)
	}
	if got := journal.Events[0]; got.FirstShard != oldFile || got.FirstReadID != first.ID || got.Status != "suspected" || !got.FirstReadAt.Equal(firstAt) {
		t.Fatalf("event = %+v", got)
	}
	journal, err = store.GetDuplicateJournal(context.Background(), DuplicateFilter{ScannerID: 1, KI: "01abc"})
	if err != nil || journal.Total == nil || *journal.Total != 0 {
		t.Fatalf("case-insensitive match: %+v, error = %v", journal, err)
	}

	archiveMonth := oldMonth.AddDate(0, -1, 0)
	archive, err := sql.Open("sqlite", filepath.Join(dir, "codes_"+archiveMonth.Format("2006_01")+".db"))
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if _, err := archive.Exec(scannerReadsSchema + "PRAGMA user_version=3;"); err != nil {
		t.Fatal(err)
	}
	filter := DuplicateFilter{ScannerID: 1, Month: archiveMonth.Format("2006-01")}
	journal, err = store.GetDuplicateJournal(context.Background(), filter)
	if err != nil || journal.Available || journal.Total != nil {
		t.Fatalf("archive without schema = %+v, error = %v", journal, err)
	}
	if err := MigrateCodesShard(archive); err != nil {
		t.Fatal(err)
	}
	journal, err = store.GetDuplicateJournal(context.Background(), filter)
	if err != nil || !journal.Available || journal.Total == nil || *journal.Total != 0 {
		t.Fatalf("migrated archive = %+v, error = %v", journal, err)
	}
}

func TestMonolithScanSchemas(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, StorageModeMonolith)
	config := models.ScannerConfig{ID: 1, LineID: 2}
	read, shard, err := store.RecordStreamRead(config, 0, "test", nil, time.Now())
	if err != nil || read == nil || shard != "rovnoMark.db" {
		t.Fatalf("read = %+v, shard = %s, error = %v", read, shard, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = New(dir, StorageModeMonolith)
	defer store.Close()
	reads, err := store.GetRecentScannerReads(config.ID, 10)
	if err != nil || len(reads) != 1 || reads[0].ID != read.ID {
		t.Fatalf("reads = %+v, error = %v", reads, err)
	}
}
