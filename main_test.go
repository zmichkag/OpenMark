package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"rovnoMark/internal/api"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strings"
	"testing"
)

func TestAppendAPIValidatesMarkingCodes(t *testing.T) {
	store := storage.New(t.TempDir())
	defer store.Close()
	if err := store.SaveLine(models.LineConfig{ID: 1, Name: "Тестовая линия", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	taskID, err := store.CreateTask(1, "CZDM.rox", "DATAMATRIX", "{}", "RND_TEST")
	if err != nil {
		t.Fatal(err)
	}
	manager := core.NewPrinterManager()
	processor := &core.TaskProcessor{Store: store, Manager: manager}
	routes := api.NewServer(store, manager, nil, processor, true, nil, nil, nil).InitRoutes()

	const valid = "0104600840749372215!IS(;<GS>93dGVz"
	for _, tt := range []struct {
		name       string
		codes      []string
		status     int
		storedSize int
	}{
		{"missing GS", []string{"<fcn>" + valid, "0104600840749372215!IS(;93dGVz"}, http.StatusUnprocessableEntity, 0},
		{"valid batch", []string{valid, "0104600840749372211ABCDE\x1d93a1B2"}, http.StatusOK, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body, err := json.Marshal(map[string][]string{"codes": tt.codes})
			if err != nil {
				t.Fatal(err)
			}
			path := fmt.Sprintf("/api/task/append?task_id=%d", taskID)
			rec := httptest.NewRecorder()
			routes.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
			if rec.Code != tt.status {
				t.Fatalf("HTTP %d, want %d, body: %s", rec.Code, tt.status, rec.Body)
			}
			if tt.status == http.StatusUnprocessableEntity && !strings.Contains(rec.Body.String(), "индексе 1") {
				t.Fatalf("ошибка не указывает на второй код: %s", rec.Body)
			}
			stored, err := store.GetTaskCodesDump(t.Context(), int(taskID))
			if err != nil || len(stored) != tt.storedSize {
				t.Fatalf("сохранено %d кодов вместо %d, ошибка: %v", len(stored), tt.storedSize, err)
			}
		})
	}
}
