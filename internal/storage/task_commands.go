package storage

import "rovnoMark/internal/models"

func (s *Store) BeginTaskStop(taskID, lineID int) error {
	res, err := s.db.Exec(`UPDATE tasks SET status='stopping' WHERE id=? AND line_id=?
	 AND status IN ('created','ready','active','pausing','paused','failed','stopping')
	 AND NOT EXISTS (SELECT 1 FROM tasks other WHERE other.line_id=? AND other.id<>?
	 AND other.status IN ('ready','active','pausing','paused','stopping'))`, taskID, lineID, lineID, taskID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrTaskStateConflict
	}
	return nil
}

// Append must never revive a paused, failed or terminal task.
func (s *Store) ActivateReadyTask(taskID int) error {
	return s.TransitionTaskStatus(taskID, models.TaskStateInitializing, models.TaskStateActive)
}

func (s *Store) DeliveryBounds(taskID, printerID int) (maxIndex, unknown int, err error) {
	db, unlock, err := s.lockTaskCodesDB(taskID)
	if err != nil {
		return 0, 0, err
	}
	defer unlock()
	err = db.QueryRow(`SELECT COALESCE(MAX(printer_index),0),
	 COALESCE(SUM(CASE WHEN send_attempted_at IS NOT NULL AND delivery_state='unknown' AND status<>'printed' THEN 1 ELSE 0 END),0)
	 FROM task_codes WHERE task_id=? AND printer_id=?`, taskID, printerID).Scan(&maxIndex, &unknown)
	return
}
