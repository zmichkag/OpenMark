package api

import (
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"

	"rovnoMark/internal/storage"
)

func (s *Server) handleCodeInfoV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только GET")
		return
	}

	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		sendJSONError(w, http.StatusBadRequest, "Некорректная кодировка параметров запроса")
		return
	}
	months := 2
	if query.Has("months") {
		months, err = strconv.Atoi(query.Get("months"))
		if err != nil {
			sendJSONError(w, http.StatusBadRequest, "Параметр months должен быть положительным целым числом")
			return
		}
	}

	result, err := s.store.GetCodeInfo(r.Context(), query.Get("dm"), months)
	if errors.Is(err, storage.ErrInvalidCodeInfoQuery) {
		sendJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		slog.Error("Ошибка поиска информации о коде", "error", err)
		sendJSONError(w, http.StatusInternalServerError, "Ошибка чтения данных о коде")
		return
	}
	if result.Match == storage.CodeMatchNone {
		sendJSON(w, http.StatusNotFound, result)
		return
	}
	sendJSON(w, http.StatusOK, result)
}
