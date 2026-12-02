package core

import (
	"context"
	"errors"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"sync"
	"testing"
	"time"
)

func TestFeedGateTimeoutKeepsAdmissionClosed(t *testing.T) {
	g := newFeedGate(10, false)
	release, err := g.acquire(10)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.closeAndWait(ctx, 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait=%v", err)
	}
	if _, err := g.acquire(10); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("new send=%v", err)
	}
	if err := g.open(10); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("opened before drain: %v", err)
	}
	release()
	release()
	if err := g.closeAndWait(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if err := g.open(11); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("wrong task=%v", err)
	}
	if err := g.open(10); err != nil {
		t.Fatal(err)
	}
	release, err = g.acquire(10)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

type blockingFeedPrinter struct {
	Printer
	mu      sync.Mutex
	indices []int
	entered chan struct{}
	release chan struct{}
	sendErr error
}

func (*blockingFeedPrinter) GetBufferFreeSpace() (int, error) { return 1, nil }
func (p *blockingFeedPrinter) PrintBatchIndexed(_ string, index int, codes []string) (int, error) {
	p.mu.Lock()
	p.indices = append(p.indices, index)
	first := len(p.indices) == 1
	p.mu.Unlock()
	if first && p.entered != nil {
		close(p.entered)
		<-p.release
	}
	if p.sendErr != nil {
		return 0, p.sendErr
	}
	return len(codes), nil
}

func feedTestProcessor(t *testing.T, p Printer) (*TaskProcessor, int, int, models.PrinterConfig) {
	t.Helper()
	s := storage.New(t.TempDir())
	t.Cleanup(func() { s.Close() })
	if err := s.SaveLine(models.LineConfig{Name: "Line", IsActive: true, PauseResumeEnabled: true}); err != nil {
		t.Fatal(err)
	}
	lines, err := s.GetAllLines()
	if err != nil {
		t.Fatal(err)
	}
	line := lines[0].ID
	cfg := models.PrinterConfig{ID: 5, Name: "Test", DriverType: "fake", IsActive: true}
	if _, err := s.SavePrinter(cfg); err != nil {
		t.Fatal(err)
	}
	if err := s.AssignPrinterToLine(line, cfg.ID, "SINGLE"); err != nil {
		t.Fatal(err)
	}
	id, err := s.CreateTask(line, "label", "DATAMATRIX", "{}", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetTaskStatus(int(id), models.TaskStateActive); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendTaskCodes(int(id), []models.InboundCodeItem{{Code: "one"}, {Code: "two"}}); err != nil {
		t.Fatal(err)
	}
	m := NewPrinterManager()

	m.printers[cfg.ID] = p
	m.configs[cfg.ID] = cfg
	return &TaskProcessor{Store: s, Manager: m}, line, int(id), cfg
}

func TestLineBarrierWaitsForSendAndDoesNotReserveMoreCodes(t *testing.T) {
	p := &blockingFeedPrinter{entered: make(chan struct{}), release: make(chan struct{})}
	tp, line, task, cfg := feedTestProcessor(t, p)
	done := make(chan error, 1)
	go func() { done <- tp.sendBatch(line, task, cfg, true, 1) }()
	select {
	case <-p.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("send did not start")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tp.BlockLineFeed(ctx, line, task); !errors.Is(err, context.Canceled) {
		t.Fatalf("pause=%v", err)
	}
	if err := tp.sendBatch(line, task, cfg, true, 1); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("second send=%v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("send finished before release: %v", err)
	default:
	}
	close(p.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := tp.BlockLineFeed(context.Background(), line, task); err != nil {
		t.Fatal(err)
	}
	if err := tp.Store.SetTaskStatus(task, models.TaskStatePaused); err != nil {
		t.Fatal(err)
	}
	if err := tp.OpenLineFeed(line, task); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("opened paused task: %v", err)
	}
	if err := tp.Store.SetTaskStatus(task, models.TaskStateActive); err != nil {
		t.Fatal(err)
	}
	if err := tp.OpenLineFeed(line, task); err != nil {
		t.Fatal(err)
	}
	if err := tp.sendBatch(line, task, cfg, true, 1); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.indices) != 2 || p.indices[0] != 1 || p.indices[1] != 2 {
		t.Fatalf("sent indices=%v", p.indices)
	}
}

func TestLineSendFailureBlocksAndPersistsReason(t *testing.T) {
	p := &blockingFeedPrinter{sendErr: errors.New("lost ACK")}
	tp, line, task, cfg := feedTestProcessor(t, p)
	if err := tp.sendBatch(line, task, cfg, true, 1); !errors.Is(err, p.sendErr) {
		t.Fatalf("send=%v", err)
	}
	c, err := tp.Store.GetTaskControl(task)
	if err != nil || c.ResumeBlockReason == "" {
		t.Fatalf("control=%+v err=%v", c, err)
	}
	if err := tp.OpenLineFeed(line, task); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("opened uncertain delivery: %v", err)
	}
	if err := tp.sendBatch(line, task, cfg, true, 1); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("sent after failure: %v", err)
	}
	// A fresh processor also observes the durable block, without RAM history.
	restarted := &TaskProcessor{Store: tp.Store, Manager: tp.Manager}
	if err := restarted.sendBatch(line, task, cfg, true, 1); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("sent after restart: %v", err)
	}
}

func TestTaskTrackingWaitsForLastWorker(t *testing.T) {
	tp := &TaskProcessor{activeTasks: map[int]int{1: 2}}
	tp.stopTaskTracking(1)
	if tp.activeTasks[1] != 1 {
		t.Fatal("task forgotten while worker still running")
	}
	tp.stopTaskTracking(1)
	if _, ok := tp.activeTasks[1]; ok {
		t.Fatal("task retained after final worker")
	}
}

func TestLineReadyDoesNotLatchGateClosedBeforeAppend(t *testing.T) {
	p := &blockingFeedPrinter{}
	tp, line, task, cfg := feedTestProcessor(t, p)
	if err := tp.Store.SetTaskStatus(task, models.TaskStateInitializing); err != nil {
		t.Fatal(err)
	}
	if err := tp.sendBatch(line, task, cfg, true, 1); !errors.Is(err, ErrLineFeedBlocked) {
		t.Fatalf("ready send=%v", err)
	}
	if err := tp.Store.SetTaskStatus(task, models.TaskStateActive); err != nil {
		t.Fatal(err)
	}
	if err := tp.sendBatch(line, task, cfg, true, 1); err != nil {
		t.Fatalf("first active send=%v", err)
	}
}

func TestLinePausingBlocksInitialValentinArm(t *testing.T) {
	for _, state := range []models.TaskState{models.TaskStatePausing, models.TaskStatePaused} {
		t.Run(string(state), func(t *testing.T) {
			tp, line, task, _ := feedTestProcessor(t, &blockingFeedPrinter{})
			if err := tp.Store.SetTaskStatus(task, state); err != nil {
				t.Fatal(err)
			}
			// A nil driver makes any unintended call fail immediately.
			if err := tp.pushSingleValentinCode(line, task, 5, "SINGLE", nil, false, true); !errors.Is(err, ErrLineFeedBlocked) {
				t.Fatalf("initial send=%v", err)
			}
			codes, err := tp.Store.GetPendingCodes(task, 10)
			if err != nil || len(codes) != 2 {
				t.Fatalf("reserved while paused: %v %v", codes, err)
			}
		})
	}
}
