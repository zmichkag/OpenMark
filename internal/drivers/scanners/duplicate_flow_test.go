package scanners

import (
	"context"
	"fmt"
	"net"
	"rovnoMark/internal/core"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strings"
	"testing"
	"time"
)

const (
	codeA    = "0104601234567890215AbC01<GS>93CcKk"
	codeB    = "0104601234567890215abc01<GS>93CcKk"
	codeC    = "0104601234567890215AbC02<GS>93CcKk"
	longCode = "0104601234567890215AbC012345678<GS>93CcKk"
)

func TestDuplicateAcceptance(t *testing.T) {
	run := func(t *testing.T, frames []string, delays []time.Duration, wantSuspects, wantScans int) {
		t.Helper()
		store := storage.New(t.TempDir())
		defer store.Close()
		manager := core.NewScannerManager(store)
		cfg := models.ScannerConfig{ID: 1, LineID: 1, SettingsJSON: `{"duplicate_detection_enabled":true}`}
		taskID, err := store.CreateTask(cfg.LineID, "", "", "", "")
		if err != nil {
			t.Fatal(err)
		}
		camera := testCamera(manager, cfg, len(frames))
		start := time.Now()
		for i, frame := range frames {
			at := start.Add(time.Duration(i) * time.Millisecond)
			if delays != nil {
				at = start.Add(delays[i])
			}
			sendTestFrame(camera, at, frame)
		}
		close(camera.events)
		if err := manager.Close(); err != nil {
			t.Fatal(err)
		}
		journal, err := store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: cfg.ID})
		if err != nil || journal.Total == nil || *journal.Total != wantSuspects {
			t.Fatalf("journal = %+v, expected %d suspects, error = %v", journal, wantSuspects, err)
		}
		reads, err := store.GetTaskScanReadsDump(t.Context(), int(taskID))
		if err != nil || len(reads) != wantScans {
			t.Fatalf("got %d reads, expected %d, error = %v", len(reads), wantScans, err)
		}
		for _, event := range journal.Events {
			if event.FirstReadID == 0 || event.FirstShard != journal.Shard ||
				event.KI == "" || event.TaskID != int(taskID) || !event.FirstReadAt.Before(event.RepeatReadAt) {
				t.Fatalf("event = %+v", event)
			}
		}
	}

	n := "Region22,NoRead"
	r := "Noread"
	for _, tt := range []struct {
		name     string
		frames   []string
		delays   []time.Duration
		suspects int
		scans    int
	}{
		{"two NoReads", []string{codeA, n, r, codeA}, nil, 0, 1},
		{"two NoReads outside timer", []string{codeA, n, r, codeA}, []time.Duration{0, time.Second, time.Second, 2 * time.Second}, 0, 2},
		{"three NoReads and extra frame", []string{codeA, n, r, n, codeA, codeA}, nil, 1, 1},
		{"two returns after NoReads", []string{codeA, n, r, n, codeA, n, r, n, codeA}, nil, 2, 1},
		{"other exact KI preserves case", []string{codeA, codeB, codeA}, nil, 1, 2},
		{"unknown interrupts NoReads", []string{codeA, n, n, "NoReads", r, codeA}, nil, 0, 1},
		{"unsupported KI does not act as a separator", []string{codeA, longCode, codeA}, nil, 0, 2},
		{"sliding timer", []string{codeA, codeA, codeA}, []time.Duration{0, 1500 * time.Millisecond, 3 * time.Second}, 0, 1},
		{"inclusive two seconds", []string{codeA, codeA}, []time.Duration{0, 2 * time.Second}, 0, 2},
		{"three KIs twice", []string{codeA, n, n, n, n, codeB, n, n, n, n, codeC, n, n, n, n,
			codeA, n, n, n, n, codeB, n, n, n, n, codeC}, nil, 3, 3},
		{"key omits tail and separators", []string{codeA, "]d20104601234567890215AbC01\x1d93Zz12", "(01)04601234567890(21)5AbC01(93)Zz34"}, nil, 0, 1},
	} {
		t.Run(tt.name, func(t *testing.T) { run(t, tt.frames, tt.delays, tt.suspects, tt.scans) })
	}
	for _, distinct := range []int{99, 100} {
		t.Run(fmt.Sprintf("%d distinct between sightings", distinct), func(t *testing.T) {
			frames := []string{codeA}
			for i := range distinct {
				frames = append(frames, fmt.Sprintf("0104601234567890215%05d<GS>93CcKk", i))
			}
			want := 0
			if distinct == 99 {
				want = 1
			}
			run(t, append(frames, codeA), nil, want, distinct+1)
		})
	}
}

func TestLongAI21RemainsInScanJournal(t *testing.T) {
	const embedded29A = "0104601234567890215ABCde2993XYZ<GS>93CcKk"
	const embedded29B = "0104601234567890215ABCde2993UVW<GS>93CcKk"
	for _, tt := range []struct {
		name        string
		first, next string
		want        []string
	}{
		{"same long code", longCode, longCode, []string{longCode}},
		{"real GS after embedded 29", embedded29A, embedded29B, []string{embedded29A, embedded29B}},
	} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/detection=%t", tt.name, enabled), func(t *testing.T) {
				store := storage.New(t.TempDir())
				defer store.Close()
				manager := core.NewScannerManager(store)
				cfg := models.ScannerConfig{ID: 1, LineID: 1, SettingsJSON: fmt.Sprintf(`{"duplicate_detection_enabled":%t}`, enabled)}
				taskID, err := store.CreateTask(cfg.LineID, "", "", "", "")
				if err != nil {
					t.Fatal(err)
				}
				camera := testCamera(manager, cfg, 8)
				start := time.Now()
				sendTestFrame(camera, start, "]d2"+strings.ReplaceAll(tt.first, "<GS>", "\x1d"))
				for i := 1; i <= 3; i++ {
					sendTestFrame(camera, start.Add(time.Duration(i)*time.Millisecond), "NoRead")
				}
				sendTestFrame(camera, start.Add(time.Second), strings.ReplaceAll(tt.next, "<GS>", "\x1d"))
				close(camera.events)
				if err := manager.Close(); err != nil {
					t.Fatal(err)
				}
				reads, err := store.GetTaskScanReadsDump(t.Context(), int(taskID))
				if err != nil {
					t.Fatalf("reads = %+v, error = %v", reads, err)
				}
				journal, err := store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: cfg.ID})
				if err != nil || journal.Total == nil || *journal.Total != 0 || len(reads) != len(tt.want) {
					t.Fatalf("reads = %+v, expected %v, duplicate events = %+v, error = %v", reads, tt.want, journal.Events, err)
				}
				for i, read := range reads {
					if read.Code != tt.want[i] {
						t.Fatalf("read %d = %q, want %q", i, read.Code, tt.want[i])
					}
				}
			})
		}
	}
}

func TestReconnectKeepsWindowWithoutUsingLastKI(t *testing.T) {
	for _, tt := range []struct {
		name        string
		second      []string
		wantSuspect bool
	}{
		{"first frame after reconnect", []string{codeA}, false},
		{"different KI in new stream", []string{codeB, codeA}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := storage.New(t.TempDir())
			defer store.Close()
			manager := core.NewScannerManager(store)
			cfg := models.ScannerConfig{ID: 1, LineID: 1, SettingsJSON: `{"duplicate_detection_enabled":true}`}
			taskID, err := store.CreateTask(cfg.LineID, "", "", "", "")
			if err != nil {
				t.Fatal(err)
			}
			camera := testCamera(manager, cfg, 8)
			for _, frames := range [][]string{{codeA, codeB}, tt.second} {
				server, client := net.Pipe()
				done := make(chan struct{})
				go func() {
					defer close(done)
					defer server.Close()
					_ = camera.readConnection(server)
				}()
				_, err := fmt.Fprint(client, strings.Join(frames, "\n")+"\n")
				client.Close()
				<-done
				if err != nil {
					t.Fatal(err)
				}
			}
			close(camera.events)
			if err := manager.Close(); err != nil {
				t.Fatal(err)
			}
			reads, err := store.GetTaskScanReadsDump(t.Context(), int(taskID))
			if err != nil || len(reads) != 2+len(tt.second) {
				t.Fatalf("reads = %+v, error = %v", reads, err)
			}
			journal, err := store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: cfg.ID})
			if err != nil {
				t.Fatal(err)
			}
			if !tt.wantSuspect {
				if len(journal.Events) != 0 {
					t.Fatalf("old stream triggered a suspicion: %+v", journal.Events)
				}
				return
			}
			if len(journal.Events) != 1 || journal.Events[0].Reason != models.DuplicateAfterOtherKI ||
				journal.Events[0].FirstReadID != reads[0].ID || !journal.Events[0].RepeatReadAt.Equal(reads[3].ReadAt) {
				t.Fatalf("journal = %+v, reads = %+v", journal.Events, reads)
			}
		})
	}
}

func testCamera(manager *core.ScannerManager, cfg models.ScannerConfig, buffer int) *TCPDriver {
	camera := &TCPDriver{
		events: make(chan core.ScanEvent, buffer), ctx: context.Background(),
		cancel: func() {}, task: manager.WatchScanTask(cfg), config: cfg,
	}
	manager.AddScanner(cfg, func() core.Scanner { return camera })
	return camera
}

func sendTestFrame(camera *TCPDriver, at time.Time, frame string) {
	var task storage.ScanTask
	if camera.task != nil {
		task = camera.task(at)
	}
	camera.handleReceivedFrame([]byte(frame+"\n"), at, task, false)
}

func TestDuplicateStreamBoundaries(t *testing.T) {
	store := storage.New(t.TempDir())
	defer store.Close()
	manager := core.NewScannerManager(store)
	cfg := models.ScannerConfig{ID: 1, LineID: 1, SettingsJSON: `{"duplicate_detection_enabled":true}`}
	firstTask, err := store.CreateTask(cfg.LineID, "", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	first := testCamera(manager, cfg, 30)
	sendTestFrame(first, time.Now(), codeA)
	sendTestFrame(first, time.Now(), "NoRead")
	sendTestFrame(first, time.Now(), "NoRead")
	sendTestFrame(first, time.Now(), "NoRead")
	first.emit(core.ScanEvent{Discontinuity: true})
	sendTestFrame(first, time.Now(), codeA)
	close(first.events)
	cfg.SettingsJSON = `{"duplicate_detection_enabled":true,"duplicate_min_noreads":4}`
	camera := testCamera(manager, cfg, 30)
	sendTestFrame(camera, time.Now(), codeB)
	sendTestFrame(camera, time.Now(), codeA)

	otherCfg := cfg
	otherCfg.ID++
	other := testCamera(manager, otherCfg, 4)
	sendTestFrame(other, time.Now(), codeA)
	close(other.events)
	queuedAt := time.Now()
	queuedTask := camera.task(queuedAt)
	if err := store.SetTaskStatus(int(firstTask), models.TaskStateStopped); err != nil {
		t.Fatal(err)
	}
	noTaskAt := time.Now()
	noTask := camera.task(noTaskAt)
	secondTask, err := store.CreateTask(cfg.LineID, "", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	camera.handleReceivedFrame([]byte(codeC), queuedAt, queuedTask, false)
	camera.handleReceivedFrame([]byte(codeC), noTaskAt, noTask, false)
	sendTestFrame(camera, time.Now(), codeA)
	close(camera.events)
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err := store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: cfg.ID})
	if err != nil || len(journal.Events) != 1 || journal.Events[0].TaskID != int(firstTask) ||
		journal.Events[0].Reason != models.DuplicateAfterOtherKI || journal.Events[0].MinNoReads != 4 {
		t.Fatalf("journal = %+v, error = %v", journal, err)
	}
	reads, err := store.GetTaskScanReadsDump(t.Context(), int(secondTask))
	if err != nil || len(reads) != 1 || reads[0].Code != codeA {
		t.Fatalf("new task reads = %+v, error = %v", reads, err)
	}
	reads, err = store.GetTaskScanReadsDump(t.Context(), int(firstTask))
	if err != nil || len(reads) != 6 || reads[len(reads)-1].Code != codeC {
		t.Fatalf("old task reads = %+v, error = %v", reads, err)
	}
	journal, err = store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: otherCfg.ID})
	if err != nil || len(journal.Events) != 0 {
		t.Fatalf("other camera = %+v, error = %v", journal, err)
	}

	restarted := core.NewScannerManager(store)
	camera = testCamera(restarted, cfg, 4)
	sendTestFrame(camera, time.Now(), codeB)
	sendTestFrame(camera, time.Now(), codeA)
	close(camera.events)
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: cfg.ID})
	if err != nil || len(journal.Events) != 1 {
		t.Fatalf("after restart = %+v, error = %v", journal, err)
	}
}

func TestTCPKeepsTaskOfBufferedFrames(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	at := time.Now()
	first, second := storage.ScanTask{ID: 1, Since: at}, storage.ScanTask{ID: 2, Since: at}
	task := first
	camera := &TCPDriver{events: make(chan core.ScanEvent), ctx: context.Background(),
		task: func(time.Time) storage.ScanTask { return task }}
	done := make(chan error, 1)
	go func() { done <- camera.readConnection(server) }()
	<-camera.events // Начало потока.
	go func() { _, _ = fmt.Fprint(client, codeA+"\n"+codeB+"\n"+codeC) }()
	if got := <-camera.events; got.Task != first {
		t.Fatalf("first frame = %+v", got)
	}
	task = second
	if got := <-camera.events; got.Task != first {
		t.Fatalf("buffered frame = %+v", got)
	}
	if _, err := fmt.Fprint(client, "\n"+codeA+"\n"); err != nil {
		t.Fatal(err)
	}
	if got := <-camera.events; !got.Task.Since.IsZero() || got.KI == "" {
		t.Fatalf("frame spanning task boundary = %+v", got)
	}
	if got := <-camera.events; got.Task != second {
		t.Fatalf("new task frame = %+v", got)
	}
	client.Close()
	<-done
}

func TestDuplicateDetectionPreservesLegacyModes(t *testing.T) {
	for _, tt := range []struct {
		settings string
		noReads  int
	}{
		{`{"trigger_mode":"freerun","duplicate_detection_enabled":false}`, 0},
		{`{"trigger_mode":"hardware","duplicate_detection_enabled":true}`, 3},
	} {
		store := storage.New(t.TempDir())
		manager := core.NewScannerManager(store)
		cfg := models.ScannerConfig{ID: 1, LineID: 1, SettingsJSON: tt.settings}
		taskID, err := store.CreateTask(1, "", "", "", "")
		if err != nil {
			t.Fatal(err)
		}
		camera := testCamera(manager, cfg, 8)
		start := time.Now()
		sendTestFrame(camera, start, codeA)
		for i := range 3 {
			sendTestFrame(camera, start.Add(time.Duration(i)*time.Second), "NoRead")
		}
		sendTestFrame(camera, start.Add(3*time.Second), codeA)
		sendTestFrame(camera, start.Add(5*time.Second), codeA)
		close(camera.events)
		manager.Close()
		reads, err := store.GetTaskScanReadsDump(t.Context(), int(taskID))
		if err != nil || len(reads) != 2+tt.noReads {
			t.Fatalf("settings %s: reads = %+v, error = %v", tt.settings, reads, err)
		}
		journal, err := store.GetDuplicateJournal(context.Background(), storage.DuplicateFilter{ScannerID: cfg.ID})
		if err != nil || len(journal.Events) != 0 {
			t.Fatalf("settings %s: journal = %+v, error = %v", tt.settings, journal, err)
		}
		store.Close()
	}
}
