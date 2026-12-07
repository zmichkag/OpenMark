package storage

import (
	"log/slog"
	"time"
)

// ScanTask фиксирует принадлежность принятого кадра. Нулевое Since
// означает, что принадлежность установить не удалось.
type ScanTask struct {
	ID    int
	Since time.Time
}

func (s *Store) WatchScanTask(lineID int) func(time.Time) ScanTask {
	s.scanTaskMu.Lock()
	if s.scanTasks == nil {
		s.scanTasks = make(map[int]ScanTask)
	}
	if snapshot := s.scanTasks[lineID]; snapshot.Since.IsZero() {
		s.scanTasks[lineID] = snapshot
		s.refreshScanTaskLocked(lineID)
	}
	s.scanTaskMu.Unlock()

	return func(at time.Time) ScanTask {
		s.scanTaskMu.RLock()
		snapshot := s.scanTasks[lineID]
		s.scanTaskMu.RUnlock()
		if at.Before(snapshot.Since) {
			return ScanTask{}
		}
		return snapshot
	}
}

func (s *Store) refreshScanTaskLocked(lineID int) {
	previous, watched := s.scanTasks[lineID]
	if !watched {
		return
	}
	taskID, err := s.GetActiveTaskByLine(lineID)
	if err != nil {
		s.scanTasks[lineID] = ScanTask{}
		slog.Error("Не удалось определить задание для кадров камеры", "line_id", lineID, "err", err)
		return
	}
	if previous.ID != taskID || previous.Since.IsZero() {
		s.scanTasks[lineID] = ScanTask{ID: taskID, Since: time.Now()}
	}
}
