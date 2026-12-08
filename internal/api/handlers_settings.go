package api

import "net/http"

func (s *Server) handleSettingsEquipment(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSONError(w, http.StatusMethodNotAllowed, "Разрешен только GET")
		return
	}

	lines, err := s.store.GetLineConfigs()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения линий: "+err.Error())
		return
	}
	printers, err := s.store.GetAllPrinters()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения принтеров: "+err.Error())
		return
	}
	scanners, err := s.store.GetAllScanners()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения сканеров: "+err.Error())
		return
	}
	assignments, err := s.store.GetAssignments()
	if err != nil {
		sendJSONError(w, http.StatusInternalServerError, "Ошибка получения привязок: "+err.Error())
		return
	}

	sendJSON(w, http.StatusOK, map[string]interface{}{
		"lines":       lines,
		"printers":    printers,
		"scanners":    scanners,
		"assignments": assignments,
	})
}
