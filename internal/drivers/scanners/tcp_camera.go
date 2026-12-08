package scanners

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"rovnoMark/internal/core"
	"rovnoMark/internal/core/marking"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	connectTimeout    = 2 * time.Second
	reconnectInterval = time.Second
	duplicateWindow   = 5 * time.Second
)

var regionFramePattern = regexp.MustCompile(`(?i)^Region\d+\s*,\s*(.*)$`)
var cameraMarkingPrefix = regexp.MustCompile(`^01[0-9]{14}21`)

type TCPDriver struct {
	config models.ScannerConfig
	events chan core.ScanEvent

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
	task   func(time.Time) storage.ScanTask

	mu              sync.RWMutex
	status          core.ScannerStatus
	conn            net.Conn
	lastEmittedCode string
	lastEmittedAt   time.Time
}

func NewTCPCamera(config models.ScannerConfig, task func(time.Time) storage.ScanTask) *TCPDriver {
	ctx, cancel := context.WithCancel(context.Background())
	driver := &TCPDriver{
		config: config,
		events: make(chan core.ScanEvent, 256),
		ctx:    ctx,
		cancel: cancel,
		task:   task,
	}
	driver.wg.Add(1)
	go driver.run()
	return driver
}

func (driver *TCPDriver) run() {
	defer driver.wg.Done()
	defer close(driver.events)

	endpoint := net.JoinHostPort(driver.config.Address, strconv.Itoa(driver.config.Port))
	for {
		if driver.ctx.Err() != nil {
			return
		}

		conn, err := net.DialTimeout("tcp", endpoint, connectTimeout)
		if err != nil {
			driver.setOffline(err)
			if !waitContext(driver.ctx, reconnectInterval) {
				return
			}
			continue
		}
		driver.setConnection(conn)
		err = driver.readConnection(conn)
		_ = conn.Close()
		if driver.ctx.Err() != nil {
			return
		}
		driver.setOffline(err)
		if !waitContext(driver.ctx, reconnectInterval) {
			return
		}
	}
}

func (driver *TCPDriver) readConnection(conn net.Conn) error {
	var source io.Reader = conn
	var stream *cameraStream
	if driver.task != nil {
		driver.emit(core.ScanEvent{Discontinuity: true})
		stream = &cameraStream{Reader: conn, task: driver.task}
		source = stream
	}
	reader := bufio.NewReaderSize(source, 64*1024)
	for {
		if stream != nil {
			stream.frameTask = stream.lastTask
			stream.started = reader.Buffered() > 0
		}
		raw, err := reader.ReadBytes('\n')
		if len(raw) > 0 {
			if stream == nil {
				driver.handleFrame(raw)
			} else {
				driver.handleReceivedFrame(raw, stream.at, stream.frameTask, err != nil)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return fmt.Errorf("соединение закрыто камерой")
			}
			return err
		}
	}
}

// cameraStream сохраняет время и задание блока TCP до разбора и очереди кадров.
type cameraStream struct {
	io.Reader
	task      func(time.Time) storage.ScanTask
	at        time.Time
	lastTask  storage.ScanTask
	frameTask storage.ScanTask
	started   bool
}

func (stream *cameraStream) Read(p []byte) (int, error) {
	n, err := stream.Reader.Read(p)
	if n > 0 {
		stream.at = time.Now()
		stream.lastTask = stream.task(stream.at)
		if !stream.started {
			stream.frameTask = stream.lastTask
			stream.started = true
		} else if stream.frameTask != stream.lastTask {
			stream.frameTask = storage.ScanTask{}
		}
	}
	return n, err
}

func (driver *TCPDriver) handleFrame(raw []byte) {
	driver.handleReceivedFrame(raw, time.Now(), storage.ScanTask{}, false)
}

func (driver *TCPDriver) handleReceivedFrame(raw []byte, now time.Time, task storage.ScanTask, incomplete bool) {
	text := strings.TrimSpace(string(raw))
	payload := text
	if match := regionFramePattern.FindStringSubmatch(text); match != nil {
		payload = strings.TrimSpace(match[1])
	}
	isNoRead := payload == "Noread" || payload == "NoRead"

	driver.mu.Lock()
	driver.status.TotalScans++
	driver.status.LastHeartbeat = now
	if payload == "" {
		driver.mu.Unlock()
		if driver.task != nil {
			driver.emit(core.ScanEvent{Timestamp: now, Task: task})
		}
		return
	}
	if isNoRead {
		driver.status.NoReads++
		driver.mu.Unlock()
		event := core.ScanEvent{
			ScannerID: strconv.Itoa(driver.config.ID),
			Code:      payload,
			RawData:   []byte(payload),
			Timestamp: now,
			IsNoRead:  true,
			Task:      task,
		}
		if driver.task != nil && incomplete {
			event.Code = ""
			event.IsNoRead = false
		}
		driver.emit(event)
		return
	}

	code := normalizeScannedCode(payload)
	driver.status.GoodScans++
	driver.status.LastCode = code
	driver.status.LastReadAt = now
	if driver.task != nil {
		driver.mu.Unlock()
		event := core.ScanEvent{
			ScannerID: strconv.Itoa(driver.config.ID),
			RawData:   []byte(payload),
			Timestamp: now,
			Task:      task,
		}
		if !incomplete {
			value := cameraGS1(payload)
			if parsed, err := marking.ParseCameraGS1(value); err == nil {
				event.Code = parsed.ToDBFormat()
				event.KI = parsed.IdentificationCode()
			} else if hasCameraMarkingPayload(value) {
				// Формат маркировки может не поддерживаться детектором. Сохраняем полный код в обычном журнале.
				event.Code = value
			}
		}
		driver.emit(event)
		return
	}
	duplicate := code == driver.lastEmittedCode && now.Sub(driver.lastEmittedAt) < duplicateWindow
	if !duplicate {
		driver.lastEmittedCode = code
		driver.lastEmittedAt = now
	}
	driver.mu.Unlock()
	if duplicate {
		return
	}

	event := core.ScanEvent{
		ScannerID: strconv.Itoa(driver.config.ID),
		Code:      code,
		RawData:   []byte(payload),
		Timestamp: now,
	}
	driver.emit(event)
}

func hasCameraMarkingPayload(value string) bool {
	canonical := marking.NormalizeToCanonical(value)
	prefix := cameraMarkingPrefix.FindString(canonical)
	serial := canonical[len(prefix):]
	return prefix != "" && serial != "" && !strings.HasPrefix(serial, "<GS>")
}

func (driver *TCPDriver) emit(event core.ScanEvent) {
	select {
	case driver.events <- event:
	case <-driver.ctx.Done():
	}
}

func normalizeScannedCode(value string) string {
	value = cameraGS1(value)
	if parsed, err := marking.ParseAndValidateShortGS1(value); err == nil {
		return parsed.ToDBFormat()
	}
	return value
}

func cameraGS1(value string) string {
	value = strings.TrimSpace(value)
	value = strings.TrimPrefix(value, "]d2")
	value = strings.ReplaceAll(value, marking.ASCII_GS, "<GS>")

	// Если камера настроена на вывод AI в скобках: (01)046...(21)5...(93)...
	if strings.HasPrefix(value, "(01)") {
		value = strings.Replace(value, "(01)", "01", 1)
		value = strings.Replace(value, "(21)", "21", 1)
		value = strings.Replace(value, "(91)", "<GS>91", 1)
		value = strings.Replace(value, "(92)", "<GS>92", 1)
		value = strings.Replace(value, "(93)", "<GS>93", 1)
	}

	return value
}

func (driver *TCPDriver) setConnection(conn net.Conn) {
	driver.mu.Lock()
	driver.conn = conn
	driver.status.Online = true
	driver.status.LastError = ""
	driver.status.LastHeartbeat = time.Now()
	driver.mu.Unlock()
}

func (driver *TCPDriver) setOffline(err error) {
	driver.mu.Lock()
	driver.conn = nil
	driver.status.Online = false
	if err != nil {
		driver.status.LastError = err.Error()
	}
	driver.mu.Unlock()
}

func (driver *TCPDriver) GetStatus(ctx context.Context) (core.ScannerStatus, error) {
	select {
	case <-ctx.Done():
		return core.ScannerStatus{}, ctx.Err()
	default:
	}
	driver.mu.RLock()
	defer driver.mu.RUnlock()
	return driver.status, nil
}

func (driver *TCPDriver) Events() <-chan core.ScanEvent {
	return driver.events
}

func (driver *TCPDriver) SoftwareTrigger(context.Context) error {
	return fmt.Errorf("программный триггер TCP-камеры не настроен")
}

func (driver *TCPDriver) Close() error {
	driver.once.Do(func() {
		driver.cancel()
		driver.mu.RLock()
		conn := driver.conn
		driver.mu.RUnlock()
		if conn != nil {
			_ = conn.Close()
		}
		driver.wg.Wait()
	})
	return nil
}

func waitContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
