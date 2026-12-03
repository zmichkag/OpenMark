package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strings"
	"sync"
	"testing"
	"time"
)

type controlPrinter struct {
	core.Printer
	mu           sync.Mutex
	clears       int
	clearErr     error
	clearStarted chan struct{}
	clearRelease chan struct{}
}

func (*controlPrinter) GetBufferFreeSpace() (int, error)  { return 0, nil }
func (*controlPrinter) GetLastPrintedIndex() (int, error) { return 0, nil }
func (*controlPrinter) GetTotalPrints() (int64, error)    { return 0, nil }
func (p *controlPrinter) ClearQueue() error {
	p.mu.Lock()
	p.clears++
	started, release, err := p.clearStarted, p.clearRelease, p.clearErr
	p.mu.Unlock()
	if started != nil {
		close(started)
		<-release
	}
	return err
}

type resumableControlPrinter struct{ *controlPrinter }

func (*resumableControlPrinter) PauseCheckpoint(context.Context) (core.ResumeCheckpoint, error) {
	return core.ResumeCheckpoint{Session: "session", Template: "label"}, nil
}
func (*resumableControlPrinter) VerifyResume(context.Context, core.ResumeCheckpoint) (core.ResumeCheckpoint, error) {
	return core.ResumeCheckpoint{Session: "session", Template: "label"}, nil
}

func controlAPI(t *testing.T, enabled, supported bool) (*Server, http.Handler, int, int, *controlPrinter) {
	t.Helper()
	s := storage.New(t.TempDir())
	t.Cleanup(func() { s.Close() })
	if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true, PauseResumeEnabled: enabled}); err != nil {
		t.Fatal(err)
	}
	lines, _ := s.GetAllLines()
	line := lines[0].ID
	cfg := models.PrinterConfig{Name: "Fake", DriverType: "fake", IsActive: true}
	id, err := s.SavePrinter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ID = int(id)
	if err := s.AssignPrinterToLine(line, cfg.ID, "SINGLE"); err != nil {
		t.Fatal(err)
	}
	task, err := s.CreateTask(line, "label", "DATAMATRIX", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetTaskStatus(int(task), models.TaskStateActive); err != nil {
		t.Fatal(err)
	}
	p := &controlPrinter{}
	var driver core.Printer = p
	if supported {
		driver = &resumableControlPrinter{p}
	}
	m := core.NewPrinterManager()
	m.AddPrinter(cfg, driver)
	tp := &core.TaskProcessor{Store: s, Manager: m}
	server := NewServer(s, m, nil, tp, false, nil, nil, nil)
	return server, server.InitRoutes(), line, int(task), p
}
func controlRequest(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest(method, path, strings.NewReader(body)))
	return r
}

func TestActiveTasksPauseControls(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			s, h, line, task, _ := controlAPI(t, enabled, true)
			read := func() map[string]any {
				t.Helper()
				r := controlRequest(h, http.MethodGet, "/api/task/active", "")
				var tasks []map[string]any
				if r.Code != 200 {
					t.Fatalf("active=%d %s", r.Code, r.Body.String())
				}
				if err := json.Unmarshal(r.Body.Bytes(), &tasks); err != nil {
					t.Fatal(err)
				}
				if len(tasks) != 1 {
					t.Fatalf("tasks=%v", tasks)
				}
				return tasks[0]
			}
			if got := read(); got["can_pause"] != enabled || got["can_resume"] != false {
				t.Fatalf("active=%v", got)
			}
			if !enabled {
				return
			}
			r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/pause?task_id=%d", task), "")
			if r.Code != 200 {
				t.Fatalf("pause=%d %s", r.Code, r.Body.String())
			}
			if got := read(); got["can_pause"] != false || got["can_resume"] != true {
				t.Fatalf("paused=%v", got)
			}
			cmd, err := s.processor().AcquireTaskCommand(context.Background(), line, task, false)
			if err != nil {
				t.Fatal(err)
			}
			got := read()
			cmd.Finish()
			if got["can_resume"] != false || got["command_pending"] != true {
				t.Fatalf("busy=%v", got)
			}
			// A recreated processor has no session snapshot, as after a restart.
			s.taskProcessor = &core.TaskProcessor{Store: s.store, Manager: s.manager}
			if got := read(); got["can_resume"] != false || got["resume_block_reason"] == "" {
				t.Fatalf("restart=%v", got)
			}
		})
	}
}

func TestPauseResumeAPIAndAppendPreservePause(t *testing.T) {
	s, h, _, task, p := controlAPI(t, true, true)
	for i := 0; i < 2; i++ {
		r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/pause?task_id=%d", task), "")
		if r.Code != 200 {
			t.Fatalf("pause=%d %s", r.Code, r.Body.String())
		}
	}
	r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/append?task_id=%d", task), `{"codes":["new-code"]}`)
	if r.Code != 200 {
		t.Fatalf("append=%d %s", r.Code, r.Body.String())
	}
	var response map[string]any
	if err := json.Unmarshal(r.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response["pumper_started"] != false || response["task_status"] != "paused" {
		t.Fatalf("response=%v", response)
	}
	c, _ := s.store.GetTaskControl(task)
	if c.Status != models.TaskStatePaused {
		t.Fatalf("append resumed task: %s", c.Status)
	}
	for i := 0; i < 2; i++ {
		r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/resume?task_id=%d", task), "")
		if r.Code != 200 {
			t.Fatalf("resume=%d %s", r.Code, r.Body.String())
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.clears != 0 {
		t.Fatal("pause/resume cleared queue")
	}
}

func TestPauseAPIValidationAndUnsupportedDriver(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			s, h, _, task, _ := controlAPI(t, enabled, false)
			url := fmt.Sprintf("/api/task/pause?task_id=%d", task)
			if r := controlRequest(h, http.MethodGet, url, ""); r.Code != 405 {
				t.Fatalf("GET=%d", r.Code)
			}
			if r := controlRequest(h, http.MethodPost, "/api/task/pause?task_id=no", ""); r.Code != 400 {
				t.Fatalf("invalid=%d", r.Code)
			}
			if r := controlRequest(h, http.MethodPost, "/api/task/pause?task_id=999999", ""); r.Code != 404 {
				t.Fatalf("missing=%d", r.Code)
			}
			r := controlRequest(h, http.MethodPost, url, "")
			want := 200
			if !enabled {
				want = 403
			}
			if r.Code != want {
				t.Fatalf("pause=%d %s", r.Code, r.Body.String())
			}
			r = controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/resume?task_id=%d", task), "")
			want = 409
			if !enabled {
				want = 403
			}
			if r.Code != want {
				t.Fatalf("resume=%d %s", r.Code, r.Body.String())
			}
			c, _ := s.store.GetTaskControl(task)
			if enabled && (c.Status != models.TaskStatePaused || c.ResumeBlockReason == "") {
				t.Fatalf("control=%+v", c)
			}
		})
	}
}

func TestAppendRejectsTerminalTasksAndPreservesPausing(t *testing.T) {
	for _, state := range []models.TaskState{models.TaskStatePausing, models.TaskStateStopped, models.TaskStateStopping, models.TaskStateCompleted, models.TaskStateFailed} {
		t.Run(string(state), func(t *testing.T) {
			s, h, _, task, _ := controlAPI(t, true, false)
			if err := s.store.SetTaskStatus(task, state); err != nil {
				t.Fatal(err)
			}
			r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/append?task_id=%d", task), `{"codes":["code"]}`)
			want := 409
			if state == models.TaskStatePausing {
				want = 200
			}
			if r.Code != want {
				t.Fatalf("append=%d %s", r.Code, r.Body.String())
			}
			c, _ := s.store.GetTaskControl(task)
			if c.Status != state {
				t.Fatalf("state=%s want=%s", c.Status, state)
			}
			codes, err := s.store.GetPendingCodes(task, 10)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			if state == models.TaskStatePausing {
				count = 1
			}
			if len(codes) != count {
				t.Fatalf("codes=%v", codes)
			}
		})
	}
}

func TestStopRetainsLineUntilCleanupAndIsIdempotent(t *testing.T) {
	s, h, line, task, p := controlAPI(t, true, true)
	if r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/pause?task_id=%d", task), ""); r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	p.clearStarted = make(chan struct{})
	p.clearRelease = make(chan struct{})
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/stop?task_id=%d", task), "") }()
	select {
	case <-p.clearStarted:
	case <-time.After(time.Second):
		t.Fatal("cleanup did not start")
	}
	c, _ := s.store.GetTaskControl(task)
	if c.Status != models.TaskStateStopping {
		t.Fatalf("status=%s", c.Status)
	}
	if r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/create?line_id=%d", line), `{}`); r.Code != 409 {
		t.Fatalf("new task admitted: %d %s", r.Code, r.Body.String())
	}
	close(p.clearRelease)
	r := <-done
	if r.Code != 200 {
		t.Fatalf("stop=%d %s", r.Code, r.Body.String())
	}
	if r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/resume?task_id=%d", task), ""); r.Code != 409 {
		t.Fatalf("resume after stop=%d", r.Code)
	}
	if r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/stop?task_id=%d", task), ""); r.Code != 200 {
		t.Fatalf("repeat stop=%d", r.Code)
	}
	busy, err := s.store.GetActiveTaskByLine(line)
	if err != nil || busy != 0 {
		t.Fatalf("busy=%d %v", busy, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.clears != 1 {
		t.Fatalf("cleared %d times", p.clears)
	}
}

func TestStopCleanupFailureKeepsLineBusyForRetry(t *testing.T) {
	s, h, line, task, p := controlAPI(t, true, true)
	p.clearErr = errors.New("printer offline")
	url := fmt.Sprintf("/api/task/stop?task_id=%d", task)
	if r := controlRequest(h, http.MethodPost, url, ""); r.Code != 503 {
		t.Fatalf("failed stop=%d %s", r.Code, r.Body.String())
	}
	busy, err := s.store.GetActiveTaskByLine(line)
	if err != nil || busy != task {
		t.Fatalf("busy=%d %v", busy, err)
	}
	p.mu.Lock()
	p.clearErr = nil
	p.mu.Unlock()
	if r := controlRequest(h, http.MethodPost, url, ""); r.Code != 200 {
		t.Fatalf("retry stop=%d %s", r.Code, r.Body.String())
	}
}

func TestStopOfOldFailedTaskCannotClearNewTask(t *testing.T) {
	s, h, line, old, p := controlAPI(t, true, true)
	if err := s.store.SetTaskStatus(old, models.TaskStateFailed); err != nil {
		t.Fatal(err)
	}
	current, err := s.store.CreateTask(line, "current", "DATAMATRIX", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.store.SetTaskStatus(int(current), models.TaskStateActive); err != nil {
		t.Fatal(err)
	}
	r := controlRequest(h, http.MethodPost, fmt.Sprintf("/api/task/stop?task_id=%d", old), "")
	if r.Code != 409 {
		t.Fatalf("old STOP=%d %s", r.Code, r.Body.String())
	}
	c, _ := s.store.GetTaskControl(int(current))
	if c.Status != models.TaskStateActive {
		t.Fatalf("new task changed: %s", c.Status)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.clears != 0 {
		t.Fatal("old STOP cleared new task queue")
	}
}
