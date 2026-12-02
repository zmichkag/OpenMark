package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strings"
	"testing"
)

func TestCreateRejectsBusyLineIncludingPaused(t *testing.T) {
	s := storage.New(t.TempDir())
	defer s.Close()
	if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	lines, _ := s.GetAllLines()
	line := lines[0].ID
	id, err := s.CreateTask(line, "original", "", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{store: s}
	for _, state := range []models.TaskState{models.TaskStateInitializing, models.TaskStateActive, models.TaskStatePausing, models.TaskStatePaused} {
		t.Run(string(state), func(t *testing.T) {
			if err := s.SetTaskStatus(int(id), state); err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/task/create?line_id=%d", line), strings.NewReader(`{"template_name":"replacement"}`))
			rec := httptest.NewRecorder()
			server.handleTaskCreate(rec, req)
			if rec.Code != http.StatusConflict {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			tasks, err := s.GetActiveTasks(line, 0)
			if err != nil || len(tasks) != 1 || tasks[0]["template_name"] != "original" || tasks[0]["status"] != string(state) {
				t.Fatalf("current task changed: %v %v", tasks, err)
			}
		})
	}
}
