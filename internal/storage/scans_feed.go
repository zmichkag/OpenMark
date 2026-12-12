package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"rovnoMark/internal/models"
	"strings"
	"time"
)

var ErrInvalidScansFeedShard = errors.New("некорректный after_shard")

type ScanFeedItem struct {
	models.ScannerRead
	Shard string `json:"shard"`
}

type ScansFeed struct {
	Items   []ScanFeedItem `json:"items"`
	HasMore bool           `json:"has_more"`
}

func (s *Store) GetScansFeed(ctx context.Context, afterShard string, afterID int64, limit int) (ScansFeed, error) {
	items := make([]ScanFeedItem, 0)
	if s.mode == StorageModeMonolith {
		shard := s.ActiveScannerShard()
		if afterShard != "" && afterShard != shard {
			return ScansFeed{}, ErrInvalidScansFeedShard
		}
		items, err := queryScansFeed(ctx, s.db, items, shard, afterID, limit+1)
		return finishScansFeed(items, limit), err
	}

	if afterShard != "" {
		month, err := time.Parse("2006_01", afterShard)
		if err != nil || month.Format("2006_01") != afterShard {
			return ScansFeed{}, ErrInvalidScansFeedShard
		}
	}
	s.rotateCodesDBIfNeeded()
	active, shards, err := s.listCodesShards()
	if err != nil {
		return ScansFeed{}, err
	}
	start := active
	if afterShard != "" {
		start = "codes_" + afterShard + ".db"
	}
	for _, shard := range shards {
		if shard < start {
			continue
		}
		// Только активный шард и закрытые месяцы до него участвуют в ленте.
		if shard > active {
			break
		}
		var minID int64
		if shard == start {
			minID = afterID
		}
		items, err = s.queryScansFeedShard(ctx, items, shard, minID, limit+1-len(items))
		if err != nil {
			return ScansFeed{}, fmt.Errorf("чтение шарда %s: %w", shard, err)
		}
		if len(items) > limit {
			break
		}
	}
	return finishScansFeed(items, limit), nil
}

func (s *Store) queryScansFeedShard(ctx context.Context, items []ScanFeedItem, shard string, afterID int64, limit int) ([]ScanFeedItem, error) {
	db, err := s.openCodesShard(shard, "ro")
	if err != nil {
		return nil, err
	}
	defer db.Close()

	var schemaVersion int
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&schemaVersion); err != nil {
		return nil, err
	}
	if schemaVersion == 1 || schemaVersion == 2 {
		return items, nil // До версии 3 сканы в шардах не хранились.
	}
	month := strings.TrimSuffix(strings.TrimPrefix(shard, "codes_"), ".db")
	return queryScansFeed(ctx, db, items, month, afterID, limit)
}

func queryScansFeed(ctx context.Context, db *sql.DB, items []ScanFeedItem, shard string, afterID int64, limit int) ([]ScanFeedItem, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, scanner_id, line_id, task_id, task_code_id, code, match_status, read_at
		FROM scanner_reads
		WHERE id > ? AND match_status <> 'no_read'
		ORDER BY id ASC LIMIT ?`, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		item := ScanFeedItem{Shard: shard}
		if err := rows.Scan(&item.ID, &item.ScannerID, &item.LineID, &item.TaskID,
			&item.TaskCodeID, &item.Code, &item.MatchStatus, &item.ReadAt); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func finishScansFeed(items []ScanFeedItem, limit int) ScansFeed {
	if len(items) > limit {
		return ScansFeed{Items: items[:limit], HasMore: true}
	}
	return ScansFeed{Items: items}
}
