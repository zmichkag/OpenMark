package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"rovnoMark/internal/core/marking"
	"rovnoMark/internal/models"
)

const (
	CodeMatchNone     = "none"
	CodeMatchExact    = "exact"
	CodeMatchPartial  = "partial"
	codeInfoScanLimit = 5
)

var ErrInvalidCodeInfoQuery = errors.New("некорректный запрос информации о коде")

type CodeInfo struct {
	DM         string              `json:"dm"`
	Match      string              `json:"match"`
	Months     int                 `json:"months"`
	FromMonth  string              `json:"from_month"`
	ToMonth    string              `json:"to_month"`
	Shards     []string            `json:"shards"`
	Tasks      []CodeInfoTaskCode  `json:"tasks"`
	Scans      CodeInfoScans       `json:"scans"`
	Duplicates []CodeInfoDuplicate `json:"duplicates"`
}

type CodeInfoMatch struct {
	Shard string `json:"shard"`
	Match string `json:"match"`
}

type CodeInfoTaskCode struct {
	CodeInfoMatch
	ID           int           `json:"id"`
	TaskID       int           `json:"task_id"`
	Code         string        `json:"code"`
	ExternalID   string        `json:"ext_id"`
	Status       string        `json:"status"`
	PrinterID    *int          `json:"printer_id"`
	PrinterIndex *int          `json:"printer_index"`
	PrintedAt    *time.Time    `json:"printed_at"`
	Weight       string        `json:"weight"`
	Task         *CodeInfoTask `json:"task,omitempty"`
}

type CodeInfoTask struct {
	LineID    int        `json:"line_id"`
	LineName  string     `json:"line_name"`
	Template  string     `json:"template_name"`
	Status    string     `json:"status"`
	CreatedAt *time.Time `json:"created_at"`
}

type CodeInfoScanKey struct {
	CodeInfoMatch
	Code        string `json:"code"`
	ScannerID   int    `json:"scanner_id"`
	LineID      int    `json:"line_id"`
	TaskID      int    `json:"task_id,omitempty"`
	MatchStatus string `json:"match_status"`
}

type CodeInfoScan struct {
	CodeInfoScanKey
	ID         int       `json:"id"`
	TaskCodeID *int      `json:"task_code_id,omitempty"`
	ReadAt     time.Time `json:"read_at"`
}

type CodeInfoScanGroup struct {
	CodeInfoScanKey
	Count       int       `json:"count"`
	FirstReadAt time.Time `json:"first_read_at"`
	LastReadAt  time.Time `json:"last_read_at"`
}

type CodeInfoScans struct {
	Total      int                 `json:"total"`
	Aggregated bool                `json:"aggregated"`
	Items      []CodeInfoScan      `json:"items"`
	Groups     []CodeInfoScanGroup `json:"groups"`
}

type CodeInfoDuplicate struct {
	CodeInfoMatch
	models.DuplicateEvent
}

func (s *Store) GetCodeInfo(ctx context.Context, dm string, months int) (CodeInfo, error) {
	dm = marking.NormalizeToCanonical(strings.TrimPrefix(strings.TrimSpace(dm), "]d2"))
	if dm == "" {
		return CodeInfo{}, fmt.Errorf("параметр dm должен содержать код: %w", ErrInvalidCodeInfoQuery)
	}
	now := time.Now()
	if months < 1 || months > (now.Year()-1)*12+int(now.Month()) {
		return CodeInfo{}, fmt.Errorf("некорректная глубина поиска months: %w", ErrInvalidCodeInfoQuery)
	}
	current := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
	from := current.AddDate(0, 1-months, 0)
	result := CodeInfo{
		DM: dm, Match: CodeMatchNone, Months: months,
		FromMonth: from.Format("2006-01"), ToMonth: current.Format("2006-01"),
		Shards: []string{}, Tasks: []CodeInfoTaskCode{}, Duplicates: []CodeInfoDuplicate{},
		Scans: CodeInfoScans{Items: []CodeInfoScan{}, Groups: []CodeInfoScanGroup{}},
	}
	// Журнал дублей хранит КИ без криптохвоста. Полный код и КИ сравниваются отдельно.
	ki := dm
	if parsed, err := marking.ParseCameraGS1(dm); err == nil {
		ki = parsed.IdentificationCode()
	} else if prefix, _, ok := strings.Cut(dm, "<GS>"); ok && len(prefix) > 18 &&
		strings.HasPrefix(prefix, "01") && prefix[16:18] == "21" {
		ki = prefix
	}
	args := []any{dm, ki}

	if s.mode == StorageModeMonolith {
		const layout = "2006-01-02 15:04:05"
		args = append(args, from.UTC().Format(layout), current.AddDate(0, 1, 0).UTC().Format(layout))
		if err := s.readCodeInfoShard(ctx, &result, "rovnoMark.db", args); err != nil {
			return CodeInfo{}, err
		}
	} else {
		s.rotateCodesDBIfNeeded()
		_, shards, err := s.listCodesShards()
		if err != nil {
			return CodeInfo{}, err
		}
		first := from.Format("codes_2006_01.db")
		last := current.Format("codes_2006_01.db")
		for i := len(shards) - 1; i >= 0; i-- {
			shard := shards[i]
			if shard < first || shard > last {
				continue
			}
			if err := s.readCodeInfoShard(ctx, &result, shard, args); err != nil {
				return CodeInfo{}, err
			}
		}
	}
	if err := s.attachCodeInfoTasks(ctx, result.Tasks); err != nil {
		return CodeInfo{}, err
	}
	result.finish()
	return result, nil
}

func (s *Store) readCodeInfoShard(ctx context.Context, result *CodeInfo, shard string, args []any) error {
	db, err := s.openCodesShard(shard, "ro")
	if err != nil {
		return fmt.Errorf("открытие %s: %w", shard, err)
	}
	defer db.Close()
	if err := result.readShard(ctx, db, shard, args, s.mode == StorageModeMonolith); err != nil {
		return fmt.Errorf("чтение %s: %w", shard, err)
	}
	return nil
}

func (r *CodeInfo) readShard(ctx context.Context, db *sql.DB, shard string, args []any, monolith bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	version := TargetCodesSchemaVersion
	if !monolith {
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
	}
	if err := r.readTaskCodes(ctx, tx, shard, version, args, monolith); err != nil {
		return err
	}
	if version >= 3 {
		if err := r.readScans(ctx, tx, shard, args, monolith); err != nil {
			return err
		}
	}
	if version >= 4 {
		if err := r.readDuplicates(ctx, tx, shard, args, monolith); err != nil {
			return err
		}
	}
	r.Shards = append(r.Shards, shard)
	return nil
}

// Имена столбцов задаются запросами ниже. Значения поиска всегда привязаны как параметры.
func codeInfoWhere(column string) string {
	return fmt.Sprintf("(%[1]s COLLATE BINARY = ?1 OR instr(%[1]s, ?1) > 0 OR %[1]s COLLATE BINARY = ?2)", column)
}

func codeInfoDateWindow(column string) string {
	// SQLite хранит UTC, в том числе даты из Go с суффиксом зоны, который datetime() не разбирает.
	timestamp := "replace(substr(CAST(" + column + " AS TEXT), 1, 19), 'T', ' ')"
	return " AND " + timestamp + " >= ?3 AND " + timestamp + " < ?4"
}

func (r *CodeInfo) matched(shard, stored string) CodeInfoMatch {
	match := CodeMatchPartial
	if stored == r.DM {
		match = CodeMatchExact
	}
	if r.Match != CodeMatchExact {
		r.Match = match
	}
	return CodeInfoMatch{Shard: shard, Match: match}
}

func (r *CodeInfo) readTaskCodes(ctx context.Context, tx *sql.Tx, shard string, version int, args []any, monolith bool) error {
	weight := "COALESCE(c.weight, '')"
	if version < 2 {
		weight = "''"
	}
	query := `SELECT c.id, COALESCE(c.task_id, 0), c.code, COALESCE(c.ext_id, ''),
		COALESCE(c.status, ''), c.printer_id, c.printer_index, c.printed_at, ` + weight + ` FROM task_codes c`
	where := codeInfoWhere("c.code")
	if monolith {
		query += " LEFT JOIN tasks t ON t.id = c.task_id"
		where += codeInfoDateWindow("COALESCE(c.printed_at, t.created_at)")
	}
	rows, err := tx.QueryContext(ctx, query+" WHERE "+where+" ORDER BY c.id DESC", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item CodeInfoTaskCode
		if err := rows.Scan(&item.ID, &item.TaskID, &item.Code, &item.ExternalID, &item.Status,
			&item.PrinterID, &item.PrinterIndex, &item.PrintedAt, &item.Weight); err != nil {
			return err
		}
		item.CodeInfoMatch = r.matched(shard, item.Code)
		r.Tasks = append(r.Tasks, item)
	}
	return rows.Err()
}

func (r *CodeInfo) readScans(ctx context.Context, tx *sql.Tx, shard string, args []any, monolith bool) error {
	where := codeInfoWhere("code") + " AND COALESCE(match_status, '') <> 'no_read'"
	if monolith {
		where += codeInfoDateWindow("read_at")
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, scanner_id, line_id, COALESCE(task_id, 0), task_code_id,
		code, COALESCE(match_status, ''), read_at FROM scanner_reads WHERE `+where+" ORDER BY id DESC", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	groupIndex := make(map[CodeInfoScanKey]int)
	for rows.Next() {
		var item CodeInfoScan
		if err := rows.Scan(&item.ID, &item.ScannerID, &item.LineID, &item.TaskID, &item.TaskCodeID,
			&item.Code, &item.MatchStatus, &item.ReadAt); err != nil {
			return err
		}
		item.CodeInfoMatch = r.matched(shard, item.Code)
		r.Scans.add(item, groupIndex)
	}
	return rows.Err()
}

func (s *CodeInfoScans) add(item CodeInfoScan, groupIndex map[CodeInfoScanKey]int) {
	s.Total++
	if s.Total <= codeInfoScanLimit {
		s.Items = append(s.Items, item)
	}
	index, found := groupIndex[item.CodeInfoScanKey]
	if !found {
		groupIndex[item.CodeInfoScanKey] = len(s.Groups)
		s.Groups = append(s.Groups, CodeInfoScanGroup{
			CodeInfoScanKey: item.CodeInfoScanKey, Count: 1,
			FirstReadAt: item.ReadAt, LastReadAt: item.ReadAt,
		})
		return
	}
	group := &s.Groups[index]
	group.Count++
	if item.ReadAt.Before(group.FirstReadAt) {
		group.FirstReadAt = item.ReadAt
	}
	if item.ReadAt.After(group.LastReadAt) {
		group.LastReadAt = item.ReadAt
	}
}

func (r *CodeInfo) readDuplicates(ctx context.Context, tx *sql.Tx, shard string, args []any, monolith bool) error {
	where := codeInfoWhere("ki")
	if monolith {
		where += codeInfoDateWindow("repeat_read_at")
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+duplicateEventColumns+
		" FROM duplicate_events WHERE "+where+" ORDER BY repeat_read_at DESC, id DESC", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		event, err := scanDuplicateEvent(rows)
		if err != nil {
			return err
		}
		r.Duplicates = append(r.Duplicates, CodeInfoDuplicate{
			CodeInfoMatch: r.matched(shard, event.KI), DuplicateEvent: event,
		})
	}
	return rows.Err()
}

func (s *Store) attachCodeInfoTasks(ctx context.Context, items []CodeInfoTaskCode) error {
	tasks := make(map[int]*CodeInfoTask)
	for i := range items {
		item := &items[i]
		if task, ok := tasks[item.TaskID]; ok {
			item.Task = task
			continue
		}
		task := &CodeInfoTask{}
		err := s.db.QueryRowContext(ctx, `SELECT COALESCE(t.line_id, 0), COALESCE(l.name, ''),
			COALESCE(t.template_name, ''), COALESCE(t.status, ''), t.created_at
			FROM tasks t LEFT JOIN lines l ON l.id = t.line_id WHERE t.id = ?`, item.TaskID).
			Scan(&task.LineID, &task.LineName, &task.Template, &task.Status, &task.CreatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			task = nil
		} else if err != nil {
			return err
		}
		tasks[item.TaskID] = task
		item.Task = task
	}
	return nil
}

func (r *CodeInfo) finish() {
	slices.SortStableFunc(r.Tasks, func(a, b CodeInfoTaskCode) int { return strings.Compare(a.Match, b.Match) })
	slices.SortStableFunc(r.Duplicates, func(a, b CodeInfoDuplicate) int { return strings.Compare(a.Match, b.Match) })
	r.Scans.Aggregated = r.Scans.Total > codeInfoScanLimit
	if r.Scans.Aggregated {
		r.Scans.Items = r.Scans.Items[:0]
		slices.SortStableFunc(r.Scans.Groups, func(a, b CodeInfoScanGroup) int { return strings.Compare(a.Match, b.Match) })
	} else {
		r.Scans.Groups = r.Scans.Groups[:0]
		slices.SortStableFunc(r.Scans.Items, func(a, b CodeInfoScan) int { return strings.Compare(a.Match, b.Match) })
	}
}
