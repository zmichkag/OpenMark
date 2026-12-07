package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"rovnoMark/internal/models"
	"strings"
	"time"
)

const duplicateEventsSchema = `
	CREATE TABLE IF NOT EXISTS duplicate_events (
		id TEXT PRIMARY KEY NOT NULL,
		ki TEXT NOT NULL,
		scanner_id INTEGER NOT NULL,
		line_id INTEGER NOT NULL,
		task_id INTEGER NOT NULL,
		first_read_at DATETIME NOT NULL,
		repeat_read_at DATETIME NOT NULL,
		reason TEXT NOT NULL,
		min_noreads INTEGER NOT NULL,
		noread_count INTEGER NOT NULL,
		other_ki TEXT NOT NULL DEFAULT '',
		first_shard TEXT NOT NULL DEFAULT '',
		first_read_id INTEGER,
		status TEXT NOT NULL DEFAULT 'suspected'
	);
	CREATE INDEX IF NOT EXISTS idx_duplicates_task_scanner_time ON duplicate_events(task_id, scanner_id, repeat_read_at DESC);
	CREATE INDEX IF NOT EXISTS idx_duplicates_scanner_time ON duplicate_events(scanner_id, repeat_read_at DESC);
	CREATE INDEX IF NOT EXISTS idx_duplicates_ki ON duplicate_events(ki);
`

func (s *Store) ActiveScannerShard() string {
	s.rotateCodesDBIfNeeded()
	s.codesMu.RLock()
	defer s.codesMu.RUnlock()
	return s.scannerShardLocked()
}

func (s *Store) scannerShardLocked() string {
	if s.mode == StorageModeMonolith {
		return "rovnoMark.db"
	}
	return "codes_" + s.curMonth + ".db"
}

func (s *Store) openDuplicateShard(shard, mode string) (*sql.DB, error) {
	if filepath.Base(shard) != shard || shard == "" {
		return nil, fmt.Errorf("некорректное имя файла журнала")
	}
	path, err := filepath.Abs(filepath.Join(s.dataDir, shard))
	if err != nil {
		return nil, err
	}
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=" + mode + "&_pragma=busy_timeout(75)"}
	return sql.Open("sqlite", uri.String())
}

// RecordDuplicate повторяет запись при блокировке с тем же ID в том же файле.
// Отдельное соединение с коротким busy_timeout не занимает пул печати.
func (s *Store) RecordDuplicate(shard string, event models.DuplicateEvent) error {
	db, err := s.openDuplicateShard(shard, "rw")
	if err != nil {
		return err
	}
	defer db.Close()
	write := func() error {
		_, err := db.Exec(`
			INSERT INTO duplicate_events (
				id, ki, scanner_id, line_id, task_id, first_read_at, repeat_read_at,
				reason, min_noreads, noread_count, other_ki, first_shard, first_read_id
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, 0))
			ON CONFLICT(id) DO NOTHING`,
			event.ID, event.KI, event.ScannerID, event.LineID, event.TaskID,
			event.FirstReadAt.UTC(), event.RepeatReadAt.UTC(), event.Reason,
			event.MinNoReads, event.NoReadCount, event.OtherKI, event.FirstShard, event.FirstReadID)
		return err
	}
	err = write()
	var sqliteError interface{ Code() int }
	if errors.As(err, &sqliteError) {
		switch sqliteError.Code() & 0xff {
		case 5, 6: // SQLITE_BUSY, SQLITE_LOCKED
			err = write()
		}
	}
	return err
}

type DuplicateFilter struct {
	ScannerID int
	TaskID    int
	KI        string
	Month     string // YYYY-MM. Пустое значение означает активный файл.
	Limit     int
}

type DuplicateJournal struct {
	Shard     string                  `json:"shard"`
	Available bool                    `json:"available"`
	Total     *int                    `json:"total"`
	Events    []models.DuplicateEvent `json:"events"`
}

func (s *Store) GetDuplicateJournal(ctx context.Context, filter DuplicateFilter) (DuplicateJournal, error) {
	activeShard := s.ActiveScannerShard()
	shard := activeShard
	if filter.Month != "" && s.mode == StorageModeSharded {
		month, err := time.Parse("2006-01", filter.Month)
		if err != nil {
			return DuplicateJournal{}, err
		}
		shard = "codes_" + month.Format("2006_01") + ".db"
	}
	result := DuplicateJournal{Shard: shard, Events: []models.DuplicateEvent{}}
	db, err := s.openDuplicateShard(shard, "ro")
	if err != nil {
		return result, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		if shard != activeShard {
			if _, statErr := os.Stat(filepath.Join(s.dataDir, shard)); errors.Is(statErr, os.ErrNotExist) {
				return result, nil
			}
		}
		return result, err
	}
	defer tx.Rollback()
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sqlite_master
		WHERE type = 'table' AND name = 'duplicate_events')`).Scan(&result.Available); err != nil || !result.Available {
		return result, err
	}

	where := " WHERE scanner_id = ?"
	args := []any{filter.ScannerID}
	if filter.TaskID > 0 {
		where += " AND task_id = ?"
		args = append(args, filter.TaskID)
	}
	if filter.KI != "" {
		where += " AND ki = ?"
		args = append(args, filter.KI)
	}
	var total int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM duplicate_events"+where, args...).Scan(&total); err != nil {
		return result, err
	}
	result.Total = &total
	if filter.Limit <= 0 || filter.Limit > 500 {
		filter.Limit = 100
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, ki, scanner_id, line_id, task_id,
		first_read_at, repeat_read_at, reason, min_noreads, noread_count,
		other_ki, first_shard, COALESCE(first_read_id, 0), status FROM duplicate_events`+
		where+" ORDER BY repeat_read_at DESC, id DESC LIMIT ?", append(args, filter.Limit)...)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var event models.DuplicateEvent
		if err := rows.Scan(&event.ID, &event.KI, &event.ScannerID, &event.LineID, &event.TaskID,
			&event.FirstReadAt, &event.RepeatReadAt, &event.Reason, &event.MinNoReads, &event.NoReadCount,
			&event.OtherKI, &event.FirstShard, &event.FirstReadID, &event.Status); err != nil {
			return result, err
		}
		result.Events = append(result.Events, event)
	}
	return result, rows.Err()
}
