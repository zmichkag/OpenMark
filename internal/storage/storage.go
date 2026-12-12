package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"rovnoMark/internal/models"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

type StorageMode string

const (
	StorageModeSharded  StorageMode = "sharded"
	StorageModeMonolith StorageMode = "monolith"

	TargetMasterSchemaVersion = 6
	TargetCodesSchemaVersion  = 4 // v4: журнал подозрений на повтор маркировки
)

type weightEvent struct {
	taskID       int
	printerID    int
	printerIndex int
	mark         string
	weight       string
}

type Store struct {
	mode        StorageMode
	db          *sql.DB      // Master DB в sharded-режиме ИЛИ единая база в monolith
	codesMu     sync.RWMutex // Мьютекс активного шарда кодов
	codesDB     *sql.DB      // Активный дескриптор шарда кодов (в monolith указывает на s.db)
	curMonth    string
	dataDir     string
	scanTaskMu  sync.RWMutex
	scanTasks   map[int]ScanTask
	weightQueue chan weightEvent
	closed      bool
	closeMu     sync.Mutex
}

type ReconcileResult struct {
	TotalPrinted  int `json:"total_printed"`
	ReturnedCodes int `json:"returned_codes"`
}

type CodeReportRow struct {
	TaskID       int       `json:"task_id"`
	Code         string    `json:"code"`
	ExtID        string    `json:"ext_id"`
	Status       string    `json:"status"`
	Weight       string    `json:"weight"`
	PrinterIndex int       `json:"printer_index"`
	PrintedAt    time.Time `json:"printed_at"`
}

func openSQLite(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.Exec("PRAGMA journal_mode = WAL;")
	db.Exec("PRAGMA busy_timeout = 5000;")
	db.Exec("PRAGMA synchronous = NORMAL;")
	db.Exec("PRAGMA foreign_keys = ON;")
	return db, nil
}

func (s *Store) openCodesShard(shard, mode string) (*sql.DB, error) {
	if filepath.Base(shard) != shard || shard == "" {
		return nil, fmt.Errorf("некорректное имя файла шарда")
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

func New(baseDir string, mode ...StorageMode) *Store {
	selectedMode := StorageModeSharded
	if len(mode) > 0 && mode[0] != "" {
		selectedMode = mode[0]
	}

	if err := os.MkdirAll(baseDir, 0755); err != nil {
		log.Fatalf("Не удалось создать каталог БД %s: %v", baseDir, err)
	}

	store := &Store{
		mode:        selectedMode,
		dataDir:     baseDir,
		weightQueue: make(chan weightEvent, 2000),
	}

	if selectedMode == StorageModeMonolith {
		monoPath := filepath.Join(baseDir, "rovnoMark.db")
		db, err := openSQLite(monoPath)
		if err != nil {
			log.Fatalf("Ошибка открытия Monolith БД: %v", err)
		}
		store.db = db
		store.codesDB = db

		if err := MigrateMaster(db); err != nil {
			log.Fatalf("Критическая ошибка миграции Master схемы в Monolith БД: %v", err)
		}
		if err := migrateMonolithCodes(db); err != nil {
			log.Fatalf("Критическая ошибка миграции Codes схемы в Monolith БД: %v", err)
		}

		go store.runWeightBatchWriter()
		return store
	}

	// Sharded Mode
	masterPath := filepath.Join(baseDir, "rovnoMark_master.db")
	db, err := openSQLite(masterPath)
	if err != nil {
		log.Fatal("Ошибка открытия Master БД:", err)
	}
	store.db = db

	if err := MigrateMaster(db); err != nil {
		log.Fatalf("Критическая ошибка миграции Master БД: %v", err)
	}

	store.rotateCodesDBIfNeeded()
	go store.runWeightBatchWriter()

	return store
}

func (s *Store) getCodesDB() *sql.DB {
	if s.mode == StorageModeMonolith {
		return s.db
	}
	s.rotateCodesDBIfNeeded()
	s.codesMu.RLock()
	defer s.codesMu.RUnlock()
	return s.codesDB
}

func (s *Store) runWeightBatchWriter() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]weightEvent, 0, 50)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		s.flushWeightsToDB(batch)
		batch = batch[:0]
	}

	for {
		select {
		case ev := <-s.weightQueue:
			batch = append(batch, ev)
			if len(batch) >= 50 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (s *Store) flushWeightsToDB(events []weightEvent) {
	db := s.getCodesDB()
	tx, err := db.Begin()
	if err != nil {
		slog.Error("WEIGHT-FLUSH: Ошибка открытия транзакции", "err", err)
		return
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`
		UPDATE task_codes 
		SET weight = ? 
		WHERE task_id = ? 
		  AND (printer_index = ? OR code = ? OR code LIKE ?)`)
	if err != nil {
		slog.Error("WEIGHT-FLUSH: Ошибка Prepare", "err", err)
		return
	}
	defer stmt.Close()

	for _, ev := range events {
		cleanMark := strings.ReplaceAll(ev.mark, "\x1d", "<GS>")
		_, _ = stmt.Exec(ev.weight, ev.taskID, ev.printerIndex, cleanMark, "%"+cleanMark+"%")
	}

	if err := tx.Commit(); err != nil {
		slog.Error("WEIGHT-FLUSH: Ошибка фиксации транзакции отвесов", "err", err)
	}
}

func (s *Store) rotateCodesDBIfNeeded() {
	if s.mode == StorageModeMonolith {
		return
	}

	monthKey := time.Now().Format("2006_01")

	s.codesMu.RLock()
	if s.codesDB != nil && s.curMonth == monthKey {
		s.codesMu.RUnlock()
		return
	}
	s.codesMu.RUnlock()

	s.codesMu.Lock()
	defer s.codesMu.Unlock()

	if s.codesDB != nil && s.curMonth == monthKey {
		return
	}

	if s.codesDB != nil {
		slog.Info("Ротация хранилища кодов: контрольная точка и закрытие", "prev_month", s.curMonth)
		_, _ = s.codesDB.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
		_ = s.codesDB.Close()
	}

	shardPath := filepath.Join(s.dataDir, fmt.Sprintf("codes_%s.db", monthKey))
	shardDB, err := sql.Open("sqlite", shardPath)
	if err != nil {
		log.Fatalf("Критическая ошибка открытия шарда кодов %s: %v", shardPath, err)
	}

	shardDB.SetMaxOpenConns(1)
	shardDB.Exec("PRAGMA journal_mode = WAL;")
	shardDB.Exec("PRAGMA busy_timeout = 5000;")
	shardDB.Exec("PRAGMA synchronous = NORMAL;")
	shardDB.Exec("PRAGMA cache_size = -64000;")
	shardDB.Exec("PRAGMA temp_store = MEMORY;")
	shardDB.Exec("PRAGMA wal_autocheckpoint = 4000;")
	shardDB.Exec("PRAGMA mmap_size = 1073741824;")

	if err := MigrateCodesShard(shardDB); err != nil {
		log.Fatalf("Критическая ошибка миграции шарда кодов %s: %v", shardPath, err)
	}

	s.codesDB = shardDB
	s.curMonth = monthKey
	slog.Info("Активный шард кодов подключен", "month", monthKey, "path", shardPath)
}

func MigrateMaster(db *sql.DB) error {
	var currentVersion int
	if err := db.QueryRow("PRAGMA user_version;").Scan(&currentVersion); err != nil {
		return fmt.Errorf("ошибка чтения PRAGMA user_version Master БД: %w", err)
	}
	if currentVersion >= 2 {
		if err := ensurePrinterSettingsColumn(db); err != nil {
			return err
		}
	}

	if currentVersion >= TargetMasterSchemaVersion {
		slog.Debug("Схема Master БД актуальна", "user_version", currentVersion)
		return nil
	}

	slog.Info("Обновление схемы Master БД", "from", currentVersion, "target", TargetMasterSchemaVersion)

	migrations := map[int]string{
		1: `
		CREATE TABLE IF NOT EXISTS lines (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			description TEXT,
			is_active BOOLEAN DEFAULT 1,
			is_deleted BOOLEAN DEFAULT 0
		);

		CREATE TABLE IF NOT EXISTS printers (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			ip TEXT NOT NULL,
			port INTEGER,
			driver_type TEXT,
			raw_body TEXT DEFAULT '',
			is_active BOOLEAN DEFAULT 1,
			is_deleted BOOLEAN DEFAULT 0
		);

		CREATE TABLE IF NOT EXISTS line_printers (
			line_id INTEGER,
			printer_id INTEGER,
			role TEXT,
			PRIMARY KEY (line_id, printer_id)
		);

		CREATE TABLE IF NOT EXISTS event_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
			line_id INTEGER,
			printer_id INTEGER,
			event_type TEXT,
			message TEXT
		);

		CREATE TABLE IF NOT EXISTS tasks (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			line_id INTEGER,
			template_name TEXT,
			dynamic_field_name TEXT,
			rnd_text TEXT DEFAULT '', 
			status TEXT DEFAULT 'active',
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			static_fields_json TEXT
		);

		CREATE TABLE IF NOT EXISTS task_printer_counters (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			task_id INTEGER NOT NULL,
			line_id INTEGER NOT NULL,
			printer_id INTEGER NOT NULL,
			event_type TEXT NOT NULL,
			counter_value INTEGER NOT NULL,
			recorded_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);

		CREATE TABLE IF NOT EXISTS printer_telemetry (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
			printer_id INTEGER,
			cur_count TEXT,
			ribbon TEXT,
			status TEXT,
			template TEXT
		);

		CREATE INDEX IF NOT EXISTS idx_telemetry_time ON printer_telemetry(timestamp);
		CREATE INDEX IF NOT EXISTS idx_event_log_composite ON event_log(line_id, event_type, timestamp);
		CREATE INDEX IF NOT EXISTS idx_task_counters_task_printer ON task_printer_counters(task_id, printer_id);
		`,
		2: `
		ALTER TABLE printers ADD COLUMN settings_json TEXT DEFAULT '{}';

		CREATE TABLE IF NOT EXISTS mark_weights (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			task_id INTEGER NOT NULL,
			printer_id INTEGER NOT NULL,
			printer_index INTEGER,
			mark TEXT NOT NULL,
			weight TEXT NOT NULL,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);

		CREATE INDEX IF NOT EXISTS idx_mark_weights_task ON mark_weights(task_id);
		CREATE INDEX IF NOT EXISTS idx_mark_weights_created ON mark_weights(created_at);

		CREATE TABLE IF NOT EXISTS bizerba_responses (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			printer_id INTEGER NOT NULL,
			device TEXT NOT NULL,
			received_at TEXT NOT NULL,
			command TEXT NOT NULL,
			parameter TEXT NOT NULL,
			queue TEXT NOT NULL,
			payload TEXT NOT NULL,
			status INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_bizerba_responses_printer ON bizerba_responses(printer_id, received_at);
		`,
		3: `
		CREATE TABLE IF NOT EXISTS line_scanners (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			line_id INTEGER NOT NULL,
			name TEXT NOT NULL,
			driver_type TEXT NOT NULL,
			address TEXT NOT NULL,
			port INTEGER,
			role TEXT NOT NULL,
			target_device_id INTEGER,
			settings_json TEXT DEFAULT '{}',
			is_active BOOLEAN DEFAULT 1,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (line_id) REFERENCES lines(id),
			FOREIGN KEY (target_device_id) REFERENCES printers(id)
		);`,
	}

	migrations[4] = `SELECT 1;`
	migrations[5] = migrations[3]
	migrations[6] = `
		ALTER TABLE printers ADD COLUMN pumper_mode TEXT DEFAULT 'fast_single';
		ALTER TABLE printers ADD COLUMN buffer_limit INTEGER DEFAULT 30;
		ALTER TABLE printers ADD COLUMN lead_loop INTEGER DEFAULT 5;
	`

	for v := currentVersion + 1; v <= TargetMasterSchemaVersion; v++ {
		sqlStep, ok := migrations[v]
		if !ok {
			return fmt.Errorf("отсутствует DDL для Master версии %d", v)
		}

		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("ошибка открытия транзакции миграции Master v%d: %w", v, err)
		}

		if _, err := tx.Exec(sqlStep); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("сбой применения миграции Master v%d: %w", v, err)
		}

		if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d;", v)); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("сбой фиксации Master user_version=%d: %w", v, err)
		}

		if err := tx.Commit(); err != nil {
			return fmt.Errorf("ошибка коммита миграции Master v%d: %w", v, err)
		}
		slog.Info("Успешно применена миграция Master БД", "version", v)
	}
	if err := ensurePrinterSettingsColumn(db); err != nil {
		return err
	}

	return nil
}

func ensurePrinterSettingsColumn(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(printers)`)
	if err != nil {
		return fmt.Errorf("ошибка проверки схемы printers: %w", err)
	}
	foundTable := false
	foundColumn := false
	for rows.Next() {
		foundTable = true
		var cid, notNull, primaryKey int
		var name, columnType string
		var defaultValue sql.NullString
		if err := rows.Scan(&cid, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			_ = rows.Close()
			return fmt.Errorf("ошибка чтения схемы printers: %w", err)
		}
		if name == "settings_json" {
			foundColumn = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("ошибка обхода схемы printers: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("ошибка закрытия результата проверки printers: %w", err)
	}
	if !foundTable || foundColumn {
		return nil
	}
	if _, err := db.Exec(`ALTER TABLE printers ADD COLUMN settings_json TEXT DEFAULT '{}'`); err != nil {
		return fmt.Errorf("ошибка восстановления колонки printers.settings_json: %w", err)
	}
	return nil
}

func MigrateCodesShard(db *sql.DB) error {
	var currentVersion int
	if err := db.QueryRow("PRAGMA user_version;").Scan(&currentVersion); err != nil {
		return fmt.Errorf("ошибка чтения PRAGMA user_version шарда кодов: %w", err)
	}

	if currentVersion >= TargetCodesSchemaVersion {
		slog.Debug("Схема шарда кодов актуальна", "user_version", currentVersion)
		return nil
	}

	slog.Info("Обновление схемы шарда кодов", "from", currentVersion, "target", TargetCodesSchemaVersion)

	migrations := map[int]string{
		1: taskCodesSchema,
		2: addTaskCodeWeight,
		3: scannerReadsSchema,
		4: duplicateEventsSchema,
	}

	for v := currentVersion + 1; v <= TargetCodesSchemaVersion; v++ {
		sqlStep, ok := migrations[v]
		if !ok {
			return fmt.Errorf("отсутствует DDL для шарда кодов версии %d", v)
		}

		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("ошибка открытия транзакции миграции шарда v%d: %w", v, err)
		}
		defer tx.Rollback()

		if _, err := tx.Exec(sqlStep); err != nil {
			return fmt.Errorf("сбой применения миграции шарда v%d: %w", v, err)
		}

		if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d;", v)); err != nil {
			return fmt.Errorf("сбой фиксации user_version=%d шарда: %w", v, err)
		}

		if err := tx.Commit(); err != nil {
			return fmt.Errorf("ошибка коммита миграции шарда v%d: %w", v, err)
		}
		slog.Info("Успешно применена миграция шарда кодов", "version", v)
	}

	return nil
}

const taskCodesSchema = `
		CREATE TABLE IF NOT EXISTS task_codes (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			task_id INTEGER,
			code TEXT NOT NULL,
			ext_id TEXT DEFAULT '',
			status TEXT DEFAULT 'pending',
			printer_id INTEGER,           
			printer_index INTEGER,          
			printed_at DATETIME,
			CONSTRAINT unq_task_code UNIQUE (task_id, code)
		);

		CREATE UNIQUE INDEX IF NOT EXISTS idx_task_codes_unique_code 
			ON task_codes(task_id, code);

		CREATE INDEX IF NOT EXISTS idx_task_codes_active_queue 
			ON task_codes(task_id, printer_id, printer_index) 
			WHERE status IN ('pending', 'in_buffer');

		CREATE INDEX IF NOT EXISTS idx_task_codes_status 
			ON task_codes(task_id, status);
		`

const addTaskCodeWeight = "ALTER TABLE task_codes ADD COLUMN weight TEXT DEFAULT '';"

const scannerReadsSchema = `
	CREATE TABLE IF NOT EXISTS scanner_reads (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		scanner_id INTEGER NOT NULL,
		line_id INTEGER NOT NULL,
		task_id INTEGER,
		task_code_id INTEGER,
		code TEXT NOT NULL,
		raw_data BLOB,
		match_status TEXT DEFAULT 'unmatched',
		read_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_scanner_reads_scanner ON scanner_reads(scanner_id, id DESC);
	CREATE INDEX IF NOT EXISTS idx_scanner_reads_task_code ON scanner_reads(task_id, code);
	CREATE INDEX IF NOT EXISTS idx_scanner_reads_task_id ON scanner_reads(task_id);
`

// В единой базе user_version относится к Master-схеме.
func migrateMonolithCodes(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(taskCodesSchema + scannerReadsSchema + duplicateEventsSchema); err != nil {
		return err
	}
	var hasWeight bool
	if err := tx.QueryRow("SELECT EXISTS (SELECT 1 FROM pragma_table_info('task_codes') WHERE name = 'weight')").Scan(&hasWeight); err != nil {
		return err
	}
	if !hasWeight {
		if _, err := tx.Exec(addTaskCodeWeight); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	var lastErr error

	if s.mode == StorageModeMonolith {
		if s.db != nil {
			_, _ = s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
			if err := s.db.Close(); err != nil {
				lastErr = err
			}
			s.db = nil
			s.codesDB = nil
		}
		return lastErr
	}

	s.codesMu.Lock()
	if s.codesDB != nil {
		_, _ = s.codesDB.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
		if err := s.codesDB.Close(); err != nil {
			lastErr = err
		}
		s.codesDB = nil
	}
	s.codesMu.Unlock()

	if s.db != nil {
		_, _ = s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
		if err := s.db.Close(); err != nil {
			lastErr = err
		}
		s.db = nil
	}

	return lastErr
}

func (s *Store) AppendTaskCodes(taskID int, items []models.InboundCodeItem) error {
	db := s.getCodesDB()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`
		INSERT INTO task_codes (task_id, code, ext_id, status, printer_id, printer_index) 
		VALUES (?, ?, ?, 'pending', NULL, NULL)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, item := range items {
		if _, err := stmt.Exec(taskID, item.Code, item.ExtID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) AssignPrinterToLine(lineID, printerID int, role string) error {
	_, err := s.db.Exec(`INSERT OR REPLACE INTO line_printers (line_id, printer_id, role) VALUES (?, ?, ?)`, lineID, printerID, role)
	return err
}

func (s *Store) MovePrinterToLine(lineID, printerID int, role string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := replacePrinterAssignment(tx, printerID, lineID, role); err != nil {
		return err
	}
	return tx.Commit()
}

func replacePrinterAssignment(tx *sql.Tx, printerID, lineID int, role string) error {
	if err := deletePrinterAssignments(tx, printerID); err != nil || lineID == 0 {
		return err
	}
	result, err := tx.Exec(`
		INSERT INTO line_printers (line_id, printer_id, role)
		SELECT id, ?, ? FROM lines WHERE id = ? AND is_deleted = 0`, printerID, role, lineID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return fmt.Errorf("линия №%d не найдена", lineID)
	}
	return err
}

func (s *Store) UnassignPrinter(printerID int) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`UPDATE printers SET is_active = 0 WHERE id = ?`, printerID); err != nil {
		return err
	}
	if err := deletePrinterAssignments(tx, printerID); err != nil {
		return err
	}
	return tx.Commit()
}

func deletePrinterAssignments(tx *sql.Tx, printerID int) error {
	_, err := tx.Exec(`DELETE FROM line_printers WHERE printer_id = ?`, printerID)
	return err
}

func (s *Store) FetchAndAssignCodesAlternating(taskID int, printerID int, role string, limit int) ([]models.TaskCode, error) {
	db := s.getCodesDB()
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	targetModulo := 1
	uRole := strings.ToUpper(strings.TrimSpace(role))
	if uRole == "EVEN" || uRole == "SECONDARY" || uRole == "LANE_2" {
		targetModulo = 0
	}

	var lastIndex int
	tx.QueryRow(`SELECT COALESCE(MAX(printer_index), 0) FROM task_codes 
	             WHERE task_id = ? AND printer_id = ?`, taskID, printerID).Scan(&lastIndex)

	query := `
		SELECT id, code, COALESCE(ext_id, '') 
		FROM task_codes 
		WHERE task_id = ? 
		  AND status = 'pending' 
		  AND printer_id IS NULL 
		  AND (
		      (CASE 
		          WHEN ext_id GLOB '[0-9]*' AND ext_id != '' THEN CAST(ext_id AS INTEGER) % 2 
		          ELSE id % 2 
		       END) = ?
		  )
		ORDER BY id ASC 
		LIMIT ?`

	rows, err := tx.Query(query, taskID, targetModulo, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []models.TaskCode
	for rows.Next() {
		var tc models.TaskCode
		if err := rows.Scan(&tc.ID, &tc.Code, &tc.ExternalID); err != nil {
			return nil, err
		}
		list = append(list, tc)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, nil
	}

	stmtUpdate, err := tx.Prepare(`
		UPDATE task_codes 
		SET printer_id = ?, 
			printer_index = ?, 
			status = 'in_buffer'
		WHERE id = ?`)
	if err != nil {
		return nil, err
	}
	defer stmtUpdate.Close()

	for i := range list {
		nextIdx := lastIndex + 1 + i
		list[i].PrinterIndex = nextIdx

		if _, errExec := stmtUpdate.Exec(printerID, nextIdx, list[i].ID); errExec != nil {
			return nil, errExec
		}
	}

	return list, tx.Commit()
}

func (s *Store) FetchAndAssignCodes(taskID int, printerID int, limit int) ([]models.TaskCode, error) {
	db := s.getCodesDB()
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var lastIndex int
	tx.QueryRow(`SELECT COALESCE(MAX(printer_index), 0) FROM task_codes 
	             WHERE task_id = ? AND printer_id = ?`, taskID, printerID).Scan(&lastIndex)

	rows, err := tx.Query(`
		SELECT id, code, COALESCE(ext_id, '') FROM task_codes 
		WHERE task_id = ? AND status = 'pending' AND printer_id IS NULL 
		ORDER BY id ASC LIMIT ?`, taskID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []models.TaskCode
	for rows.Next() {
		var tc models.TaskCode
		if err := rows.Scan(&tc.ID, &tc.Code, &tc.ExternalID); err != nil {
			return nil, err
		}
		list = append(list, tc)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, nil
	}

	for i, tc := range list {
		nextIdx := lastIndex + 1 + i
		_, errExec := tx.Exec(`UPDATE task_codes SET printer_id = ?, printer_index = ?, status = 'in_buffer' 
		                       WHERE id = ?`, printerID, nextIdx, tc.ID)
		if errExec != nil {
			return nil, errExec
		}
		list[i].PrinterIndex = nextIdx
	}

	return list, tx.Commit()
}

func (s *Store) GetPendingCodes(taskID int, limit int) ([]models.TaskCode, error) {
	db := s.getCodesDB()
	query := `
		SELECT id, task_id, code, COALESCE(ext_id, ''), status, COALESCE(printer_id, 0), COALESCE(printer_index, 0) 
		FROM task_codes 
		WHERE task_id = ? AND status = 'pending' 
		ORDER BY id ASC 
		LIMIT ?`

	rows, err := db.Query(query, taskID, limit)
	if err != nil {
		return nil, fmt.Errorf("ошибка выборки pending кодов: %w", err)
	}
	defer rows.Close()

	var codes []models.TaskCode
	for rows.Next() {
		var c models.TaskCode
		if err := rows.Scan(&c.ID, &c.TaskID, &c.Code, &c.ExternalID, &c.Status, &c.PrinterID, &c.PrinterIndex); err != nil {
			return nil, fmt.Errorf("ошибка сканирования строки task_codes: %w", err)
		}
		codes = append(codes, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ошибка чтения pending кодов: %w", err)
	}
	return codes, nil
}

func (s *Store) MarkAsPrinted(taskID int, printerID int, lastIndex int) (int64, error) {
	db := s.getCodesDB()
	res, err := db.Exec(`
		UPDATE task_codes 
		SET status = 'printed', printed_at = CURRENT_TIMESTAMP 
		WHERE task_id = ? AND printer_id = ? AND printer_index <= ? AND status = 'in_buffer'`,
		taskID, printerID, lastIndex)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) UpdateCodeStatusByID(id int, status string, printerIndex int) error {
	db := s.getCodesDB()
	query := `UPDATE task_codes SET status = ?, printer_index = ?, printed_at = CURRENT_TIMESTAMP WHERE id = ?`
	_, err := db.Exec(query, status, printerIndex, id)
	if err != nil {
		return fmt.Errorf("сбой обновления статуса кода ID=%d: %w", id, err)
	}
	return nil
}

func (s *Store) GetCodePassport(code string) (map[string]interface{}, error) {
	cleanCode := strings.ReplaceAll(code, "\x1d", "<GS>")

	activeDB := s.getCodesDB()
	var taskID int
	var status, printedAt, weight string

	query := `SELECT task_id, status, COALESCE(printed_at, 'Не отпечатан'), COALESCE(weight, '') 
	          FROM task_codes WHERE code = ? OR code LIKE ? ORDER BY id DESC LIMIT 1`

	err := activeDB.QueryRow(query, cleanCode, "%"+cleanCode+"%").Scan(&taskID, &status, &printedAt, &weight)

	if s.mode == StorageModeSharded && errors.Is(err, sql.ErrNoRows) {
		files, _ := filepath.Glob(filepath.Join(s.dataDir, "codes_*.db"))
		for _, f := range files {
			if strings.Contains(f, s.curMonth) {
				continue
			}
			arcDB, errArc := sql.Open("sqlite", f+"?mode=ro")
			if errArc != nil {
				continue
			}
			errScan := arcDB.QueryRow(query, cleanCode, "%"+cleanCode+"%").Scan(&taskID, &status, &printedAt, &weight)
			arcDB.Close()
			if errScan == nil {
				err = nil
				break
			}
		}
	}

	if err != nil {
		return nil, err
	}

	var templateName, lineName string
	masterQuery := `
		SELECT t.template_name, COALESCE(l.name, '—') 
		FROM tasks t 
		LEFT JOIN lines l ON t.line_id = l.id 
		WHERE t.id = ?`
	_ = s.db.QueryRow(masterQuery, taskID).Scan(&templateName, &lineName)

	statusRu := "Загружен в очередь"
	isValid := false
	if status == "printed" {
		statusRu = "Нанесен на упаковку"
		isValid = true
	} else if status == "in_buffer" {
		statusRu = "В буфере печати"
		isValid = true
	}

	passport := map[string]interface{}{
		"batch":     fmt.Sprintf("%d", taskID),
		"product":   templateName,
		"line":      lineName,
		"printTime": printedAt,
		"status":    statusRu,
		"valid":     isValid,
		"weight":    weight,
	}
	return passport, nil
}

func (s *Store) CreateTask(lineID int, template, dynamicField, staticJSON string, rndText string) (int64, error) {
	s.scanTaskMu.Lock()
	defer s.scanTaskMu.Unlock()
	res, err := s.db.Exec(`
		INSERT INTO tasks (line_id, template_name, dynamic_field_name, static_fields_json, rnd_text, status) 
		VALUES (?, ?, ?, ?, ?, 'ready')`,
		lineID, template, dynamicField, staticJSON, rndText)
	if err != nil {
		return 0, err
	}
	s.refreshScanTaskLocked(lineID)
	return res.LastInsertId()
}

func (s *Store) GetActiveTaskByLine(lineID int) (int, error) {
	var taskID int
	query := `SELECT id FROM tasks WHERE line_id = ? AND status IN ('active', 'ready') LIMIT 1`
	err := s.db.QueryRow(query, lineID).Scan(&taskID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return taskID, err
}

func (s *Store) GetAllLines() ([]models.LineConfig, error) {
	return s.getLineConfigs(false)
}

// GetLineConfigs включает выключенные линии для экрана настроек.
func (s *Store) GetLineConfigs() ([]models.LineConfig, error) {
	return s.getLineConfigs(true)
}

func (s *Store) getLineConfigs(includeInactive bool) ([]models.LineConfig, error) {
	query := `SELECT id, name, COALESCE(description, ''), COALESCE(is_active, 0)
		FROM lines WHERE is_deleted = 0`
	if !includeInactive {
		query += " AND is_active = 1"
	}
	query += " ORDER BY name ASC"
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []models.LineConfig
	for rows.Next() {
		var l models.LineConfig
		if err := rows.Scan(&l.ID, &l.Name, &l.Description, &l.IsActive); err != nil {
			return nil, err
		}
		list = append(list, l)
	}
	return list, rows.Err()
}

func (s *Store) GetAllPrinters() ([]models.PrinterConfig, error) {
	query := `SELECT id, name, ip, port, driver_type, COALESCE(is_active, 0),
	                 COALESCE(pumper_mode, 'fast_single'), 
	                 COALESCE(buffer_limit, 30), 
	                 COALESCE(lead_loop, 5), 
	                 COALESCE(settings_json, '{}') 
	          FROM printers WHERE is_deleted = 0`
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	list := make([]models.PrinterConfig, 0)
	for rows.Next() {
		var p models.PrinterConfig
		var settingsRaw string
		var pumperMode string
		if err := rows.Scan(
			&p.ID, &p.Name, &p.IP, &p.Port, &p.DriverType, &p.IsActive,
			&pumperMode, &p.BufferLimit, &p.LeadLoop, &settingsRaw,
		); err != nil {
			return nil, fmt.Errorf("ошибка чтения конфигурации принтера: %w", err)
		}
		p.PumperMode = models.PumperMode(pumperMode)
		p.Settings = []byte(settingsRaw)
		list = append(list, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ошибка обхода конфигураций принтеров: %w", err)
	}
	return list, nil
}

func (s *Store) SavePrinter(p models.PrinterConfig) (int64, error) {
	return savePrinter(s.db, p)
}

// SavePrinterWithAssignment сохраняет настройки и заменяет привязку одной транзакцией.
// Нулевая линия снимает привязку и выключает принтер.
func (s *Store) SavePrinterWithAssignment(p models.PrinterConfig, lineID int) (int64, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	if lineID == 0 {
		p.IsActive = false
	}
	id, err := savePrinter(tx, p)
	if err != nil {
		return 0, err
	}
	if err := replacePrinterAssignment(tx, int(id), lineID, p.Role); err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

func savePrinter(db interface {
	Exec(string, ...any) (sql.Result, error)
}, p models.PrinterConfig) (int64, error) {
	query := `INSERT OR REPLACE INTO printers 
		(id, name, ip, port, driver_type, is_active, pumper_mode, buffer_limit, lead_loop, settings_json) 
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	var id interface{} = p.ID
	if p.ID == 0 {
		id = nil
	}
	settingsStr := string(p.Settings)
	if strings.TrimSpace(settingsStr) == "" {
		settingsStr = "{}"
	}

	pumperMode := string(p.GetEffectivePumperMode())
	bufferLimit := p.GetEffectiveBufferLimit()
	leadLoop := p.GetEffectiveLeadLoop()

	res, err := db.Exec(query, id, p.Name, p.IP, p.Port, p.DriverType, p.IsActive, pumperMode, bufferLimit, leadLoop, settingsStr)
	if err != nil {
		return 0, err
	}
	if p.ID == 0 {
		return res.LastInsertId()
	}
	return int64(p.ID), nil
}

func (s *Store) SaveLine(l models.LineConfig) error {
	query := `INSERT OR REPLACE INTO lines (id, name, description, is_active) VALUES (?, ?, ?, ?)`
	var id interface{} = l.ID
	if l.ID == 0 {
		id = nil
	}
	_, err := s.db.Exec(query, id, l.Name, l.Description, l.IsActive)
	return err
}

func (s *Store) GetLineActivity(lineID int) (bool, error) {
	var active bool
	err := s.db.QueryRow("SELECT COALESCE(is_active, 0) FROM lines WHERE id = ?", lineID).Scan(&active)
	return active, err
}

func (s *Store) SaveLineMetadata(l models.LineConfig) error {
	_, err := s.db.Exec("UPDATE lines SET name = ?, description = ? WHERE id = ?", l.Name, l.Description, l.ID)
	return err
}

func (s *Store) GetPrintersByLine(lineID int) ([]models.PrinterConfig, error) {
	query := `SELECT p.id, p.name, p.ip, p.port, p.driver_type, 
	                 COALESCE(lp.role, 'PRIMARY'),
	                 COALESCE(p.pumper_mode, 'fast_single'),
	                 COALESCE(p.buffer_limit, 30),
	                 COALESCE(p.lead_loop, 5),
	                 COALESCE(p.settings_json, '{}')
		FROM printers p
		JOIN line_printers lp ON p.id = lp.printer_id
		WHERE lp.line_id = ? AND p.is_active = 1`
	rows, err := s.db.Query(query, lineID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []models.PrinterConfig
	for rows.Next() {
		var p models.PrinterConfig
		var settingsRaw string
		var pumperMode string
		if err := rows.Scan(
			&p.ID, &p.Name, &p.IP, &p.Port, &p.DriverType, &p.Role,
			&pumperMode, &p.BufferLimit, &p.LeadLoop, &settingsRaw,
		); err != nil {
			slog.Error("GetPrintersByLine scan error", "err", err)
			continue
		}
		p.PumperMode = models.PumperMode(pumperMode)
		p.Settings = []byte(settingsRaw)
		list = append(list, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return list, nil
}

func (s *Store) GetPrinterLineMap() (map[int]int, error) {
	rows, err := s.db.Query("SELECT printer_id, line_id FROM line_printers")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if s.db == nil {
		return nil, fmt.Errorf("store closed")
	}

	m := make(map[int]int)
	for rows.Next() {
		var pid, lid int
		if err := rows.Scan(&pid, &lid); err != nil {
			return nil, err
		}
		m[pid] = lid
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return m, nil
}

func (s *Store) GetPrinterLineIDs(printerID int) ([]int, error) {
	rows, err := s.db.Query("SELECT line_id FROM line_printers WHERE printer_id = ? ORDER BY line_id", printerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var lineIDs []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		lineIDs = append(lineIDs, id)
	}
	return lineIDs, rows.Err()
}

func (s *Store) GetAssignments() ([]map[string]interface{}, error) {
	query := `
		SELECT l.id, l.name, p.id, p.name, lp.role 
		FROM line_printers lp
		JOIN lines l ON lp.line_id = l.id
		JOIN printers p ON lp.printer_id = p.id`
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []map[string]interface{}
	for rows.Next() {
		var lineID, printerID int
		var lName, pName, role string
		if err := rows.Scan(&lineID, &lName, &printerID, &pName, &role); err == nil {
			result = append(result, map[string]interface{}{
				"line_id":      lineID,
				"line_name":    lName,
				"printer_id":   printerID,
				"printer_name": pName,
				"role":         role,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Store) SetTaskStatus(taskID int, status models.TaskState) error {
	s.scanTaskMu.Lock()
	defer s.scanTaskMu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET status = ? WHERE id = ?`, status, taskID)
	if err == nil && len(s.scanTasks) > 0 {
		lineID, lookupErr := s.GetLineIDByTask(taskID)
		switch {
		case lookupErr == nil:
			s.refreshScanTaskLocked(lineID)
		case !errors.Is(lookupErr, sql.ErrNoRows):
			for lineID := range s.scanTasks {
				s.refreshScanTaskLocked(lineID)
			}
		}
	}
	return err
}

var ErrStoreClosed = errors.New("storage is closed")

func (s *Store) isClosed() bool {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	return s.closed || s.db == nil
}

func (s *Store) GetTaskStatus(taskID int) (string, error) {
	if s.isClosed() {
		return "", ErrStoreClosed
	}
	var status string
	err := s.db.QueryRow("SELECT status FROM tasks WHERE id = ?", taskID).Scan(&status)
	return status, err
}

func (s *Store) GetLineIDByTask(taskID int) (int, error) {
	var lineID int
	err := s.db.QueryRow("SELECT line_id FROM tasks WHERE id = ?", taskID).Scan(&lineID)
	return lineID, err
}

func (s *Store) GetTaskDynamicField(taskID int) (string, error) {
	var field string
	err := s.db.QueryRow("SELECT dynamic_field_name FROM tasks WHERE id = ?", taskID).Scan(&field)
	return field, err
}

func (s *Store) GetTaskStaticFieldsJSON(taskID int) (string, error) {
	var staticJSON string
	err := s.db.QueryRow("SELECT static_fields_json FROM tasks WHERE id = ?", taskID).Scan(&staticJSON)
	return staticJSON, err
}

func (s *Store) GetLastPrintedCodeForPrinter(taskID, printerID int) (string, time.Time, error) {
	db := s.getCodesDB()
	var code string
	var pTimeStr sql.NullString
	err := db.QueryRow(`
        SELECT code, printed_at 
        FROM task_codes 
        WHERE task_id = ? AND printer_id = ? AND status = 'printed' 
        ORDER BY printer_index DESC LIMIT 1`, taskID, printerID).Scan(&code, &pTimeStr)

	// Фоллбэк на архивы, если задача перешла границу месяца
	if s.mode == StorageModeSharded && (errors.Is(err, sql.ErrNoRows) || code == "") {
		files, _ := filepath.Glob(filepath.Join(s.dataDir, "codes_*.db"))
		for i := len(files) - 1; i >= 0; i-- {
			f := files[i]
			if strings.Contains(f, s.curMonth) {
				continue
			}
			arcDB, errArc := sql.Open("sqlite", f+"?mode=ro")
			if errArc != nil {
				continue
			}
			errScan := arcDB.QueryRow(`
				SELECT code, printed_at 
				FROM task_codes 
				WHERE task_id = ? AND printer_id = ? AND status = 'printed' 
				ORDER BY printer_index DESC LIMIT 1`, taskID, printerID).Scan(&code, &pTimeStr)
			_ = arcDB.Close()

			if errScan == nil && code != "" {
				err = nil
				break
			}
		}
	}

	if err != nil {
		return "", time.Time{}, err
	}
	t, _ := time.Parse("2006-01-02 15:04:05", pTimeStr.String)
	return code, t, nil
}

func (s *Store) GetRndTextByTask(taskID int) (string, error) {
	var rndText string
	err := s.db.QueryRow("SELECT rnd_text FROM tasks WHERE id = ?", taskID).Scan(&rndText)
	return rndText, err
}

func (s *Store) GetEventLogsHistory(filter models.LogFilter) ([]models.EventLogItem, error) {
	query := `
		SELECT e.id, e.timestamp, e.line_id, COALESCE(l.name, ''), e.printer_id, COALESCE(p.name, 'Система'), e.event_type, e.message
		FROM event_log e
		LEFT JOIN lines l ON e.line_id = l.id
		LEFT JOIN printers p ON e.printer_id = p.id
		WHERE 1=1`

	var args []interface{}
	if filter.LineID > 0 {
		query += " AND e.line_id = ?"
		args = append(args, filter.LineID)
	}
	if filter.PrinterID > 0 {
		query += " AND e.printer_id = ?"
		args = append(args, filter.PrinterID)
	}
	if filter.EventType != "" {
		query += " AND e.event_type = ?"
		args = append(args, filter.EventType)
	}
	if !filter.DateFrom.IsZero() {
		query += " AND e.timestamp >= ?"
		args = append(args, filter.DateFrom.Format("2006-01-02 15:04:05"))
	}
	if !filter.DateTo.IsZero() {
		query += " AND e.timestamp <= ?"
		args = append(args, filter.DateTo.Format("2006-01-02 15:04:05"))
	}

	query += " ORDER BY e.id DESC"
	if filter.Limit <= 0 {
		filter.Limit = 100
	}
	query += " LIMIT ?"
	args = append(args, filter.Limit)

	if filter.Offset > 0 {
		query += " OFFSET ?"
		args = append(args, filter.Offset)
	}

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var logs []models.EventLogItem
	for rows.Next() {
		var item models.EventLogItem
		var lID, pID sql.NullInt64
		if err := rows.Scan(&item.ID, &item.Timestamp, &lID, &item.LineName, &pID, &item.Printer, &item.EventType, &item.Message); err == nil {
			if lID.Valid {
				id := int(lID.Int64)
				item.LineID = &id
			}
			if pID.Valid {
				id := int(pID.Int64)
				item.PrinterID = &id
			}
			logs = append(logs, item)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if logs == nil {
		logs = make([]models.EventLogItem, 0)
	}
	return logs, nil
}

func (s *Store) GetTelemetry(printerID int, limit int) ([]map[string]interface{}, error) {
	query := `SELECT timestamp, cur_count, ribbon, status, template FROM printer_telemetry WHERE printer_id = ? ORDER BY timestamp DESC LIMIT ?`
	rows, err := s.db.Query(query, printerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []map[string]interface{}
	for rows.Next() {
		var ts, count, ribbon, status, template string
		if err := rows.Scan(&ts, &count, &ribbon, &status, &template); err != nil {
			return nil, err
		}
		result = append(result, map[string]interface{}{
			"time":     ts,
			"count":    count,
			"ribbon":   ribbon,
			"status":   status,
			"template": template,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// GetActiveTasks с вычислением статистики и поиском по шардам
func (s *Store) GetActiveTasks(lineID, printerID int) ([]map[string]interface{}, error) {
	query := `
		SELECT t.id, t.line_id, COALESCE(l.name, 'Неизвестная линия'), 
		       t.template_name, COALESCE(t.dynamic_field_name, ''), 
		       t.status, t.created_at, COALESCE(t.rnd_text, '')
		FROM tasks t
		LEFT JOIN lines l ON t.line_id = l.id
		WHERE t.status IN ('active', 'ready')`

	var args []interface{}
	if lineID > 0 {
		query += " AND t.line_id = ?"
		args = append(args, lineID)
	}
	if printerID > 0 {
		query += " AND t.line_id IN (SELECT line_id FROM line_printers WHERE printer_id = ?)"
		args = append(args, printerID)
	}
	query += " ORDER BY t.id DESC"

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	codesDB := s.getCodesDB()
	var result []map[string]interface{}

	for rows.Next() {
		var id, lID int
		var lName, template, dynamic, status, created, rndText string
		if err := rows.Scan(&id, &lID, &lName, &template, &dynamic, &status, &created, &rndText); err == nil {
			var total, printed, buffered int
			_ = codesDB.QueryRow(`
				SELECT COUNT(*), 
				       COUNT(CASE WHEN status = 'printed' THEN 1 END), 
				       COUNT(CASE WHEN status = 'in_buffer' THEN 1 END) 
				FROM task_codes WHERE task_id = ?`, id).Scan(&total, &printed, &buffered)

			var scanned int
			_ = codesDB.QueryRow(`
				SELECT COUNT(DISTINCT code) 
				FROM scanner_reads 
				WHERE task_id = ? AND match_status <> 'no_read'`, id).Scan(&scanned)

			var lastPrintedCode, lastPrintedAt sql.NullString
			_ = codesDB.QueryRow(`
				SELECT code, printed_at 
				FROM task_codes 
				WHERE task_id = ? AND status = 'printed' 
				ORDER BY printed_at DESC, id DESC LIMIT 1`, id).Scan(&lastPrintedCode, &lastPrintedAt)

			// Если задача на стыке месяцев и в текущем шарде 0 записей — сканируем архивы
			if s.mode == StorageModeSharded && total == 0 {
				files, _ := filepath.Glob(filepath.Join(s.dataDir, "codes_*.db"))
				for i := len(files) - 1; i >= 0; i-- {
					f := files[i]
					if strings.Contains(f, s.curMonth) {
						continue
					}
					arcDB, errArc := sql.Open("sqlite", f+"?mode=ro")
					if errArc != nil {
						continue
					}
					_ = arcDB.QueryRow(`
						SELECT COUNT(*), 
						       COUNT(CASE WHEN status = 'printed' THEN 1 END), 
						       COUNT(CASE WHEN status = 'in_buffer' THEN 1 END) 
						FROM task_codes WHERE task_id = ?`, id).Scan(&total, &printed, &buffered)

					_ = arcDB.QueryRow(`
						SELECT COUNT(DISTINCT code) 
						FROM scanner_reads 
						WHERE task_id = ? AND match_status <> 'no_read'`, id).Scan(&scanned)

					_ = arcDB.QueryRow(`
						SELECT code, printed_at 
						FROM task_codes 
						WHERE task_id = ? AND status = 'printed' 
						ORDER BY printed_at DESC, id DESC LIMIT 1`, id).Scan(&lastPrintedCode, &lastPrintedAt)
					_ = arcDB.Close()

					if total > 0 {
						break
					}
				}
			}

			result = append(result, map[string]interface{}{
				"task_id":            id,
				"line_id":            lID,
				"line_name":          lName,
				"template_name":      template,
				"dynamic_field_name": dynamic,
				"status":             status,
				"created_at":         created,
				"rnd_text":           rndText,
				"last_printed_code":  lastPrintedCode.String,
				"last_printed_at":    lastPrintedAt.String,
				"stats": map[string]int{
					"total":    total,
					"printed":  printed,
					"buffered": buffered,
					"scanned":  scanned,
				},
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if result == nil {
		result = make([]map[string]interface{}, 0)
	}
	return result, nil
}

// GetTaskInfo с гарантированным поиском по шардам
func (s *Store) GetTaskInfo(ctx context.Context, taskID int) (map[string]interface{}, error) {
	queryMaster := `
		SELECT t.id, t.line_id, COALESCE(l.name, 'Неизвестная линия'), t.template_name, t.status, t.created_at,
		(SELECT e.timestamp FROM event_log e WHERE e.line_id = t.line_id AND e.message LIKE '%' || CAST(t.id AS TEXT) || '%' AND (e.message LIKE '%stopped%' OR e.message LIKE '%остановк%') ORDER BY e.id DESC LIMIT 1)
		FROM tasks t
		LEFT JOIN lines l ON t.line_id = l.id
		WHERE t.id = ?`

	var tID, lineID int
	var lineName, templateName, taskStatus, startedAt string
	var stopEventAt sql.NullString

	err := s.db.QueryRowContext(ctx, queryMaster, taskID).Scan(&tID, &lineID, &lineName, &templateName, &taskStatus, &startedAt, &stopEventAt)
	if err != nil {
		return nil, err
	}

	codesDB := s.getCodesDB()
	var lastPrintedAt sql.NullString
	var totalCodes, printedCount, inBufferCount, pendingCount int

	_ = codesDB.QueryRowContext(ctx, `
		SELECT MAX(printed_at),
		       COUNT(id),
		       COUNT(CASE WHEN status = 'printed' THEN 1 END),
		       COUNT(CASE WHEN status = 'in_buffer' THEN 1 END),
		       COUNT(CASE WHEN status = 'pending' THEN 1 END)
		FROM task_codes WHERE task_id = ?`, taskID).Scan(&lastPrintedAt, &totalCodes, &printedCount, &inBufferCount, &pendingCount)

	var scannedCount int
	_ = codesDB.QueryRowContext(ctx, `
		SELECT COUNT(DISTINCT code)
		FROM scanner_reads
		WHERE task_id = ? AND match_status <> 'no_read'`, taskID).Scan(&scannedCount)

	// Если в текущем активном шарде кодов нет — сканируем архивные шарды
	if s.mode == StorageModeSharded && totalCodes == 0 {
		files, _ := filepath.Glob(filepath.Join(s.dataDir, "codes_*.db"))
		for i := len(files) - 1; i >= 0; i-- {
			f := files[i]
			if strings.Contains(f, s.curMonth) {
				continue
			}
			arcDB, errArc := sql.Open("sqlite", f+"?mode=ro")
			if errArc != nil {
				continue
			}
			var arcTotal, arcPrinted, arcBuffer, arcPending, arcScanned int
			var arcLastPrinted sql.NullString

			errScan := arcDB.QueryRowContext(ctx, `
				SELECT MAX(printed_at), COUNT(id),
				       COUNT(CASE WHEN status = 'printed' THEN 1 END),
				       COUNT(CASE WHEN status = 'in_buffer' THEN 1 END),
				       COUNT(CASE WHEN status = 'pending' THEN 1 END)
				FROM task_codes WHERE task_id = ?`, taskID).Scan(&arcLastPrinted, &arcTotal, &arcPrinted, &arcBuffer, &arcPending)

			_ = arcDB.QueryRowContext(ctx, `
				SELECT COUNT(DISTINCT code)
				FROM scanner_reads
				WHERE task_id = ? AND match_status <> 'no_read'`, taskID).Scan(&arcScanned)

			_ = arcDB.Close()

			if errScan == nil && arcTotal > 0 {
				totalCodes = arcTotal
				printedCount = arcPrinted
				inBufferCount = arcBuffer
				pendingCount = arcPending
				scannedCount = arcScanned
				lastPrintedAt = arcLastPrinted
				break
			}
		}
	}

	return map[string]interface{}{
		"task_id":              tID,
		"line_id":              lineID,
		"line_name":            lineName,
		"template_name":        templateName,
		"task_status":          taskStatus,
		"started_at":           startedAt,
		"last_code_printed_at": lastPrintedAt.String,
		"stop_event_at":        stopEventAt.String,
		"total_codes":          totalCodes,
		"printed_count":        printedCount,
		"in_buffer_count":      inBufferCount,
		"pending_count":        pendingCount,
		"scanned_count":        scannedCount,
	}, nil
}

func (s *Store) GetLiveDashboardData() (map[string]interface{}, error) {
	lines, err := s.GetAllLines()
	if err != nil {
		return nil, err
	}
	assignments, err := s.GetAssignments()
	if err != nil {
		return nil, err
	}

	linePrintersMap := make(map[int][]int)
	for _, a := range assignments {
		lID := a["line_id"].(int)
		pID := a["printer_id"].(int)
		linePrintersMap[lID] = append(linePrintersMap[lID], pID)
	}

	activeTasks, _ := s.GetActiveTasks(0, 0)
	taskByLineMap := make(map[int]map[string]interface{})
	for _, t := range activeTasks {
		lID := t["line_id"].(int)
		taskByLineMap[lID] = t
	}

	var linesData []map[string]interface{}
	totalActive := 0
	for _, l := range lines {
		lineObj := map[string]interface{}{
			"line_id":     l.ID,
			"line_name":   l.Name,
			"description": l.Description,
			"is_active":   l.IsActive,
			"printers":    linePrintersMap[l.ID],
		}
		if task, exists := taskByLineMap[l.ID]; exists {
			lineObj["current_task"] = task
			lineObj["status"] = task["status"]
			totalActive++
		} else {
			lineObj["current_task"] = nil
			lineObj["status"] = "IDLE"
		}
		linesData = append(linesData, lineObj)
	}

	return map[string]interface{}{
		"timestamp": time.Now().Format(time.RFC3339),
		"summary": map[string]interface{}{
			"total_lines":  len(lines),
			"active_tasks": totalActive,
			"idle_lines":   len(lines) - totalActive,
		},
		"lines": linesData,
	}, nil
}

func (s *Store) ReconcileAndFinalizeTaskCodes(taskID int, printerID int, lastIndex int) (*ReconcileResult, error) {
	db := s.getCodesDB()
	tx, err := db.Begin()
	if err != nil {
		return nil, fmt.Errorf("ошибка открытия транзакции сверки: %w", err)
	}
	defer tx.Rollback()

	if lastIndex > 0 {
		_, err = tx.Exec(`
			UPDATE task_codes 
			SET status = 'printed', 
			    printed_at = CURRENT_TIMESTAMP 
			WHERE task_id = ? 
			  AND printer_id = ? 
			  AND printer_index <= ? 
			  AND status = 'in_buffer'`,
			taskID, printerID, lastIndex)
		if err != nil {
			return nil, fmt.Errorf("ошибка фиксации printed кодов: %w", err)
		}
	}

	resReverted, err := tx.Exec(`
		UPDATE task_codes 
		SET status = 'pending', 
		    printer_id = NULL, 
		    printer_index = NULL 
		WHERE task_id = ? 
		  AND printer_id = ? 
		  AND status = 'in_buffer'`,
		taskID, printerID)
	if err != nil {
		return nil, fmt.Errorf("ошибка возврата неотпечатанного буфера в pending: %w", err)
	}

	returnedCount, _ := resReverted.RowsAffected()

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("ошибка фиксации транзакции сверки: %w", err)
	}

	var totalPrinted int
	err = db.QueryRow(`
		SELECT COUNT(id) 
		FROM task_codes 
		WHERE task_id = ? AND status = 'printed'`,
		taskID).Scan(&totalPrinted)
	if err != nil {
		return nil, fmt.Errorf("ошибка подсчета итоговых printed: %w", err)
	}

	return &ReconcileResult{
		TotalPrinted:  totalPrinted,
		ReturnedCodes: int(returnedCount),
	}, nil
}

func (s *Store) RecordPrinterCounterSnapshot(taskID, lineID, printerID int, eventType string, counterValue int64) error {
	query := `INSERT INTO task_printer_counters (task_id, line_id, printer_id, event_type, counter_value, recorded_at) VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)`
	_, err := s.db.Exec(query, taskID, lineID, printerID, eventType, counterValue)
	return err
}

func (s *Store) SaveEventLog(lineID *int, printerID *int, eventType string, message string) error {
	query := `INSERT INTO event_log (line_id, printer_id, event_type, message) VALUES (?, ?, ?, ?)`
	var lID, pID interface{}
	if lineID != nil && *lineID > 0 {
		lID = *lineID
	}
	if printerID != nil && *printerID > 0 {
		pID = *printerID
	}
	_, err := s.db.Exec(query, lID, pID, eventType, message)
	return err
}

func (s *Store) SaveWeightAndMarkPrinted(taskID, printerID, printerIndex int, weight string) error {
	weight = strings.TrimSpace(weight)
	if weight == "" {
		weight = "0"
	}

	db := s.getCodesDB()
	query := `
		UPDATE task_codes 
		SET weight = ?, status = 'printed', printed_at = CURRENT_TIMESTAMP 
		WHERE task_id = ? AND printer_id = ? AND printer_index = ?`

	_, err := db.Exec(query, weight, taskID, printerID, printerIndex)
	if err != nil {
		return fmt.Errorf("ошибка атомарной фиксации веса и статуса: %w", err)
	}
	return nil
}

func (s *Store) SaveMarkWeight(taskID, printerID, printerIndex int, mark, weight string) error {
	mark = strings.TrimSpace(mark)
	weight = strings.TrimSpace(weight)
	if mark == "" || weight == "" {
		return fmt.Errorf("марка и вес не должны быть пустыми")
	}

	select {
	case s.weightQueue <- weightEvent{
		taskID:       taskID,
		printerID:    printerID,
		printerIndex: printerIndex,
		mark:         mark,
		weight:       weight,
	}:
		return nil
	default:
		slog.Warn("WEIGHT-QUEUE: Переполнение буфера отвесов! Синхронный сброс...")
		return s.saveMarkWeightDirect(taskID, printerID, printerIndex, mark, weight)
	}
}

func (s *Store) saveMarkWeightDirect(taskID, printerID, printerIndex int, mark, weight string) error {
	db := s.getCodesDB()
	query := `
		UPDATE task_codes 
		SET weight = ? 
		WHERE task_id = ? 
		  AND (printer_index = ? OR code = ? OR code LIKE ?)`

	cleanMark := strings.ReplaceAll(mark, "\x1d", "<GS>")
	_, err := db.Exec(query, weight, taskID, printerIndex, cleanMark, "%"+cleanMark+"%")
	if err != nil {
		return fmt.Errorf("ошибка прямой фиксации веса в шарде: %w", err)
	}
	return nil
}

func (s *Store) SaveTelemetry(printerID int, count string, ribbon string, status string, template string) error {
	_, err := s.db.Exec(`INSERT INTO printer_telemetry (printer_id, cur_count, ribbon, status, template) VALUES (?, ?, ?, ?, ?)`,
		printerID, count, ribbon, status, template)
	return err
}

// ============================================================================
// КРОСС-ШАРДОВАЯ ВЫБОРКА И ОТЧЕТЫ (1С / MES)
// ============================================================================

// ResolveCodesShards находит все файлы шардов (codes_YYYY_MM.db), перекрывающие период
func (s *Store) ResolveCodesShards(from, to time.Time) []string {
	var shardPaths []string
	if s.mode == StorageModeMonolith {
		return shardPaths
	}

	cur := time.Date(from.Year(), from.Month(), 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(to.Year(), to.Month(), 1, 0, 0, 0, 0, time.UTC)

	for !cur.After(end) {
		mKey := cur.Format("2006_01")
		path := filepath.Join(s.dataDir, fmt.Sprintf("codes_%s.db", mKey))
		if _, err := os.Stat(path); err == nil {
			shardPaths = append(shardPaths, path)
		}
		cur = cur.AddDate(0, 1, 0)
	}
	return shardPaths
}

// GetTaskCodesReport возвращает все коды по задаче, проверяя активный и архивные шарды
func (s *Store) GetTaskCodesReport(taskID int) ([]CodeReportRow, error) {
	// 1. Попытка чтения из активного шарда
	codes, err := s.queryTaskCodesFromDB(s.getCodesDB(), taskID)
	if err == nil && len(codes) > 0 {
		return codes, nil
	}

	if s.mode == StorageModeMonolith {
		return codes, err
	}

	// 2. Если в активном пусто — перебираем архивные шарды
	files, _ := filepath.Glob(filepath.Join(s.dataDir, "codes_*.db"))
	for i := len(files) - 1; i >= 0; i-- {
		f := files[i]
		if strings.Contains(f, s.curMonth) {
			continue
		}

		arcDB, errOpen := sql.Open("sqlite", f+"?mode=ro")
		if errOpen != nil {
			continue
		}
		codes, errQuery := s.queryTaskCodesFromDB(arcDB, taskID)
		_ = arcDB.Close()

		if errQuery == nil && len(codes) > 0 {
			return codes, nil
		}
	}

	return nil, nil
}

func (s *Store) queryTaskCodesFromDB(db *sql.DB, taskID int) ([]CodeReportRow, error) {
	query := `
		SELECT task_id, code, COALESCE(ext_id, ''), status, COALESCE(weight, ''), 
		       COALESCE(printer_index, 0), COALESCE(printed_at, '')
		FROM task_codes 
		WHERE task_id = ? 
		ORDER BY id ASC`

	rows, err := db.Query(query, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []CodeReportRow
	for rows.Next() {
		var row CodeReportRow
		var pTimeStr string
		if err := rows.Scan(&row.TaskID, &row.Code, &row.ExtID, &row.Status, &row.Weight, &row.PrinterIndex, &pTimeStr); err != nil {
			return nil, err
		}
		if pTimeStr != "" {
			row.PrintedAt, _ = time.Parse("2006-01-02 15:04:05", pTimeStr)
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// GetCodesReportAcrossDateRange выгружает историю кодов за интервал дат со всех шардов
func (s *Store) GetCodesReportAcrossDateRange(from, to time.Time, status string) ([]CodeReportRow, error) {
	shards := s.ResolveCodesShards(from, to)
	if s.mode == StorageModeMonolith || len(shards) == 0 {
		return s.queryCodesRangeFromDB(s.getCodesDB(), from, to, status)
	}

	var allRows []CodeReportRow
	for _, shardPath := range shards {
		var db *sql.DB
		var err error

		if strings.Contains(shardPath, s.curMonth) {
			db = s.getCodesDB()
		} else {
			db, err = sql.Open("sqlite", shardPath+"?mode=ro")
			if err != nil {
				slog.Error("Не удалось открыть архивный шард", "path", shardPath, "err", err)
				continue
			}
		}

		rows, errQuery := s.queryCodesRangeFromDB(db, from, to, status)
		if !strings.Contains(shardPath, s.curMonth) {
			_ = db.Close()
		}

		if errQuery == nil {
			allRows = append(allRows, rows...)
		}
	}

	return allRows, nil
}

func (s *Store) queryCodesRangeFromDB(db *sql.DB, from, to time.Time, status string) ([]CodeReportRow, error) {
	query := `
		SELECT task_id, code, COALESCE(ext_id, ''), status, COALESCE(weight, ''), 
		       COALESCE(printer_index, 0), COALESCE(printed_at, '')
		FROM task_codes 
		WHERE printed_at BETWEEN ? AND ?`

	var args []any
	args = append(args, from.Format("2006-01-02 15:04:05"), to.Format("2006-01-02 15:04:05"))

	if status != "" {
		query += " AND status = ?"
		args = append(args, status)
	}
	query += " ORDER BY printed_at ASC"

	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []CodeReportRow
	for rows.Next() {
		var row CodeReportRow
		var pTimeStr string
		if err := rows.Scan(&row.TaskID, &row.Code, &row.ExtID, &row.Status, &row.Weight, &row.PrinterIndex, &pTimeStr); err != nil {
			return nil, err
		}
		if pTimeStr != "" {
			row.PrintedAt, _ = time.Parse("2006-01-02 15:04:05", pTimeStr)
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
