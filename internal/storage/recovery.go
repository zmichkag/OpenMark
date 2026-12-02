package storage

func (s *Store) PrinterExclusiveToLine(printerID, lineID int) (bool, error) {
	var count, matching int
	err := s.db.QueryRow(`SELECT COUNT(*),COALESCE(SUM(CASE WHEN line_id=? THEN 1 ELSE 0 END),0) FROM line_printers WHERE printer_id=?`, lineID, printerID).Scan(&count, &matching)
	return count == 1 && matching == 1, err
}

// Persist the closed state before constructing drivers or starting pollers.
// A new process cannot prove that the old device/session queues survived.
func (s *Store) PrepareTaskRecovery() error {
	_, err := s.db.Exec(`UPDATE tasks SET
	 status=CASE WHEN status='stopping' THEN 'stopping' ELSE 'paused' END,
	 resume_block_reason=CASE WHEN resume_block_reason<>'' THEN resume_block_reason
	 WHEN status='stopping' THEN 'Перезапуск во время СТОП: требуется повторить очистку'
	 ELSE 'После перезапуска состояние очереди неизвестно; продолжение запрещено' END
	 WHERE status IN ('ready','active','pausing','paused','stopping')`)
	return err
}

func (s *Store) saveIdlePrinter(query string, args []any, printerID int) (int64, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if printerID != 0 {
		var busy int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM tasks t JOIN line_printers lp ON lp.line_id=t.line_id
		 WHERE lp.printer_id=? AND t.status IN ('ready','active','pausing','paused','stopping')`, printerID).Scan(&busy); err != nil {
			return 0, err
		}
		if busy != 0 {
			return 0, ErrLineBusy
		}
	}
	res, err := tx.Exec(query, args...)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return id, nil
}

func (s *Store) assignIdlePrinter(lineID, printerID int, role string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var busy int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM tasks t WHERE t.status IN ('ready','active','pausing','paused','stopping')
	 AND (t.line_id=? OR t.line_id IN (SELECT line_id FROM line_printers WHERE printer_id=?))`, lineID, printerID).Scan(&busy); err != nil {
		return err
	}
	if busy != 0 {
		return ErrLineBusy
	}
	if _, err := tx.Exec(`INSERT OR REPLACE INTO line_printers(line_id,printer_id,role) VALUES(?,?,?)`, lineID, printerID, role); err != nil {
		return err
	}
	return tx.Commit()
}
