package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"rovnoMark/internal/core"
	"rovnoMark/internal/drivers/scanners"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strconv"
	"time"
)

func (s *Server) handleScanners(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		scanners, err := s.store.GetAllScanners()
		if err != nil {
			sendJSONError(w, http.StatusInternalServerError, "Ошибка получения сканеров: "+err.Error())
			return
		}
		if scanners == nil {
			scanners = []models.ScannerConfig{}
		}
		sendJSON(w, http.StatusOK, scanners)

	case http.MethodPost:
		var scanner models.ScannerConfig
		if err := json.NewDecoder(r.Body).Decode(&scanner); err != nil {
			sendJSONError(w, http.StatusBadRequest, "Ошибка разбора JSON: "+err.Error())
			return
		}
		if scanner.DriverType != "tcp_camera" {
			sendJSONError(w, http.StatusBadRequest, "Неподдерживаемый драйвер сканера: "+scanner.DriverType)
			return
		}

		s.lineSettingsMu.Lock()
		defer s.lineSettingsMu.Unlock()
		var sourceLineID int
		if scanner.ID != 0 {
			var err error
			sourceLineID, err = s.store.GetScannerLineID(scanner.ID)
			if errors.Is(err, sql.ErrNoRows) {
				sendJSONError(w, http.StatusBadRequest, "Сканер не найден")
				return
			}
			if err != nil {
				sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения привязки сканера: "+err.Error())
				return
			}
		}
		if !s.requireIdleLines(w, sourceLineID, scanner.LineID) {
			return
		}

		id, err := s.store.SaveLineScanner(scanner)
		if err != nil {
			sendJSONError(w, http.StatusBadRequest, "Ошибка сохранения сканера: "+err.Error())
			return
		}
		scanner.ID = int(id)
		if s.scannerMgr != nil {
			if scanner.IsActive {
				s.scannerMgr.AddScanner(scanner, func() core.Scanner {
					return scanners.NewTCPCamera(scanner, s.scannerMgr.WatchScanTask(scanner))
				})
			} else if err := s.scannerMgr.RemoveScanner(scanner.ID); err != nil {
				sendJSONError(w, http.StatusInternalServerError, "Ошибка остановки сканера: "+err.Error())
				return
			}
		}
		sendJSON(w, http.StatusOK, map[string]interface{}{
			"status":     "saved",
			"scanner_id": id,
		})

	default:
		sendJSONError(w, http.StatusMethodNotAllowed, "Метод не поддерживается")
	}
}

func (s *Server) handleScannerReads(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Метод не поддерживается")
		return
	}
	scannerID, err := strconv.Atoi(r.URL.Query().Get("scanner_id"))
	if err != nil || scannerID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Некорректный scanner_id")
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	reads, err := s.store.GetRecentScannerReads(scannerID, limit)
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения чтений сканера: "+err.Error())
		return
	}
	sendJSON(w, http.StatusOK, reads)
}

func (s *Server) handleScansFeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только метод GET")
		return
	}
	query := r.URL.Query()
	var afterID int64
	if raw := query.Get("after_id"); raw != "" {
		var err error
		afterID, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || afterID < 0 {
			sendJSONError(w, http.StatusBadRequest, "Некорректный after_id")
			return
		}
	}
	limit := 100
	if raw := query.Get("limit"); raw != "" {
		var err error
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 500 {
			sendJSONError(w, http.StatusBadRequest, "limit должен быть от 1 до 500")
			return
		}
	}
	feed, err := s.store.GetScansFeed(r.Context(), query.Get("after_shard"), afterID, limit)
	if errors.Is(err, storage.ErrInvalidScansFeedShard) {
		sendJSONError(w, http.StatusBadRequest, "Некорректный after_shard")
		return
	}
	if err != nil {
		slog.Error("Ошибка чтения ленты сканов", "err", err)
		sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения ленты сканов")
		return
	}
	sendJSON(w, http.StatusOK, feed)
}

func (s *Server) handleScannerDuplicates(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Метод не поддерживается")
		return
	}
	query := r.URL.Query()
	scannerID, err := strconv.Atoi(query.Get("scanner_id"))
	if err != nil || scannerID <= 0 {
		sendJSONError(w, http.StatusBadRequest, "Некорректный scanner_id")
		return
	}
	var taskID int
	if raw := query.Get("task_id"); raw != "" {
		taskID, err = strconv.Atoi(raw)
		if err != nil || taskID <= 0 {
			sendJSONError(w, http.StatusBadRequest, "Некорректный task_id")
			return
		}
	}
	month := query.Get("month")
	if month != "" {
		if _, err := time.Parse("2006-01", month); err != nil {
			sendJSONError(w, http.StatusBadRequest, "Месяц должен быть в формате YYYY-MM")
			return
		}
	}
	limit, _ := strconv.Atoi(query.Get("limit"))
	journal, err := s.store.GetDuplicateJournal(r.Context(), storage.DuplicateFilter{
		ScannerID: scannerID, TaskID: taskID, Month: month, KI: query.Get("ki"), Limit: limit,
	})
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения журнала подозрений: "+err.Error())
		return
	}
	sendJSON(w, http.StatusOK, journal)
}
