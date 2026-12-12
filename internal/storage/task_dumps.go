package storage

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"rovnoMark/internal/models"
	"time"
)

func (s *Store) GetTaskCodesDump(ctx context.Context, taskID int) ([]models.TaskCode, error) {
	return readTaskDump(ctx, s, taskID, queryTaskCodesDump)
}

func (s *Store) GetTaskScanReadsDump(ctx context.Context, taskID int) ([]models.ScannerRead, error) {
	return readTaskDump(ctx, s, taskID, queryTaskScanReadsDump)
}

func readTaskDump[T any](ctx context.Context, s *Store, taskID int, query func(context.Context, *sql.DB, int, int) ([]T, error)) ([]T, error) {
	var id int
	if err := s.db.QueryRowContext(ctx, "SELECT id FROM tasks WHERE id = ?", taskID).Scan(&id); err != nil {
		return nil, err
	}

	result := make([]T, 0)
	if s.mode == StorageModeMonolith {
		rows, err := query(ctx, s.db, id, TargetCodesSchemaVersion)
		return append(result, rows...), err
	}

	_, shards, err := s.listCodesShards()
	if err != nil {
		return nil, err
	}
	for _, shard := range shards {
		db, err := s.openCodesShard(shard, "ro")
		if err != nil {
			return nil, fmt.Errorf("открытие шарда %s: %w", shard, err)
		}
		var version int
		if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("чтение версии шарда %s: %w", shard, err)
		}
		rows, err := query(ctx, db, id, version)
		_ = db.Close()
		if err != nil {
			return nil, fmt.Errorf("чтение шарда %s: %w", shard, err)
		}
		result = append(result, rows...)
	}
	return result, nil
}

func (s *Store) listCodesShards() (active string, shards []string, err error) {
	// Дождаться завершения ротации перед получением списка файлов.
	s.codesMu.RLock()
	active = s.scannerShardLocked()
	entries, err := os.ReadDir(s.dataDir)
	s.codesMu.RUnlock()
	if err != nil {
		return "", nil, fmt.Errorf("чтение каталога шардов: %w", err)
	}
	for _, entry := range entries {
		shard := entry.Name()
		if _, err := time.Parse("codes_2006_01.db", shard); err == nil && !entry.IsDir() {
			shards = append(shards, shard)
		}
	}
	return active, shards, nil
}
