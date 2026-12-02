package storage

import (
	"database/sql"
	"errors"
	"fmt"
	"rovnoMark/internal/models"
)

var (
	ErrLineBusy             = errors.New("линия занята незавершённым заданием")
	ErrTaskStateConflict    = errors.New("состояние задания изменилось")
	ErrTaskShardUnavailable = errors.New("шард кодов задания не совпадает с текущим: подача запрещена")
)

type TaskControl struct {
	LineID             int
	Status             models.TaskState
	PauseResumeEnabled bool
	ResumeBlockReason  string
	CodesMonth         string
	Template           string
}

func (s *Store) GetTaskControl(taskID int) (TaskControl, error) {
	var c TaskControl
	if s.isClosed() {
		return c, ErrStoreClosed
	}
	err := s.db.QueryRow(`SELECT t.line_id, t.status, COALESCE(l.pause_resume_enabled, 0),
	 t.resume_block_reason, t.codes_month, COALESCE(t.template_name,'') FROM tasks t LEFT JOIN lines l ON l.id=t.line_id
	 WHERE t.id=?`, taskID).Scan(&c.LineID, &c.Status, &c.PauseResumeEnabled, &c.ResumeBlockReason, &c.CodesMonth, &c.Template)
	return c, err
}

// TransitionTaskStatus prevents a delayed command from reviving a stopped task.
func (s *Store) TransitionTaskStatus(taskID int, from, to models.TaskState) error {
	res, err := s.db.Exec(`UPDATE tasks SET status=? WHERE id=? AND status=?`, to, taskID, from)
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

func (s *Store) SetResumeBlockReason(taskID int, reason string) error {
	_, err := s.db.Exec(`UPDATE tasks SET resume_block_reason=? WHERE id=?`, reason, taskID)
	return err
}

func (s *Store) saveLineWithPauseSetting(l models.LineConfig) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if l.ID != 0 {
		var previous bool
		var previousActive bool
		err := tx.QueryRow(`SELECT pause_resume_enabled,is_active FROM lines WHERE id=?`, l.ID).Scan(&previous, &previousActive)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil && (previous != l.PauseResumeEnabled || previousActive != l.IsActive) {
			var busy int
			if err := tx.QueryRow(`SELECT COUNT(*) FROM tasks WHERE line_id=? AND status IN ('ready','active','pausing','paused','stopping')`, l.ID).Scan(&busy); err != nil {
				return err
			}
			if busy != 0 {
				return ErrLineBusy
			}
		}
	}
	var id any = l.ID
	if l.ID == 0 {
		id = nil
	}
	_, err = tx.Exec(`INSERT INTO lines(id,name,description,is_active,pause_resume_enabled) VALUES(?,?,?,?,?)
	 ON CONFLICT(id) DO UPDATE SET name=excluded.name, description=excluded.description,
	 is_active=excluded.is_active, pause_resume_enabled=excluded.pause_resume_enabled`,
		id, l.Name, l.Description, l.IsActive, l.PauseResumeEnabled)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// Keep the shard open for the entire transaction. Cross-month continuation is
// rejected until task-aware access to historical shards is implemented.
func (s *Store) lockTaskCodesDB(taskID int) (*sql.DB, func(), error) {
	c, err := s.GetTaskControl(taskID)
	if err != nil {
		return nil, nil, err
	}
	db := s.getCodesDB()
	s.codesMu.RLock()
	if db != s.codesDB || (s.mode == StorageModeSharded && c.CodesMonth != s.curMonth) {
		s.codesMu.RUnlock()
		return nil, nil, ErrTaskShardUnavailable
	}
	return db, s.codesMu.RUnlock, nil
}

// Selection already durably records an unknown attempt before calling a driver.
// A successful ACK refines delivery, independently of physical print status.
func (s *Store) RecordDeliveryResult(taskID, printerID int, codes []models.TaskCode, accepted int) error {
	if accepted < 0 || accepted > len(codes) {
		return fmt.Errorf("invalid accepted count %d", accepted)
	}
	db, unlock, err := s.lockTaskCodesDB(taskID)
	if err != nil {
		return err
	}
	defer unlock()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, code := range codes {
		state := "unknown"
		if i < accepted {
			state = "accepted"
		}
		res, err := tx.Exec(`UPDATE task_codes SET delivery_state=?
		 WHERE id=? AND task_id=? AND printer_id=? AND send_attempted_at IS NOT NULL`, state, code.ID, taskID, printerID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("delivery attempt missing for code %d", code.ID)
		}
	}
	return tx.Commit()
}

// Infer old schemas by their actual tables, including old monolith databases
// whose PRAGMA user_version describes Master rather than Codes.
func codesSchemaVersion(db *sql.DB) (int, bool, error) {
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS component_schema_versions(component TEXT PRIMARY KEY, version INTEGER NOT NULL)`); err != nil {
		return 0, false, err
	}
	var master, codes, scanners int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='tasks'`).Scan(&master); err != nil {
		return 0, false, err
	}
	var v int
	err := db.QueryRow(`SELECT version FROM component_schema_versions WHERE component='codes'`).Scan(&v)
	if err == nil {
		return v, master != 0, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='task_codes'`).Scan(&codes); err != nil {
		return 0, false, err
	}
	if codes == 0 {
		return 0, master != 0, nil
	}
	v = 1
	rows, err := db.Query(`PRAGMA table_info(task_codes)`)
	if err != nil {
		return 0, false, err
	}
	hasWeight, hasAttempt, hasDelivery := false, false, false
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var def any
		if err := rows.Scan(&cid, &name, &typ, &notNull, &def, &pk); err != nil {
			rows.Close()
			return 0, false, err
		}
		hasWeight = hasWeight || name == "weight"
		hasAttempt = hasAttempt || name == "send_attempted_at"
		hasDelivery = hasDelivery || name == "delivery_state"
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, false, err
	}
	if hasWeight {
		v = 2
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='scanner_reads'`).Scan(&scanners); err != nil {
		return 0, false, err
	}
	if hasWeight && scanners != 0 {
		v = 3
	}
	if v == 3 && hasAttempt && hasDelivery {
		v = 4
	}
	return v, master != 0, nil
}
