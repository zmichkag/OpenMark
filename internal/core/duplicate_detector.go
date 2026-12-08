package core

import (
	"container/list"
	"crypto/rand"
	"log/slog"
	"math"
	"rovnoMark/internal/models"
	"rovnoMark/internal/storage"
	"time"
)

const (
	duplicateKILimit = 100
	streamReadDelay  = 2 * time.Second
)

type kiObservation struct {
	key        string
	firstAt    time.Time
	firstID    int
	firstShard string
}

type streamReadTime struct {
	key string
	at  time.Time
}

type streamReadFilter struct {
	byKI map[string]*list.Element
	lru  list.List
}

func (filter *streamReadFilter) allow(key string, at time.Time) bool {
	if filter.byKI == nil {
		filter.byKI = make(map[string]*list.Element)
	}
	for oldest := filter.lru.Back(); oldest != nil; oldest = filter.lru.Back() {
		last := oldest.Value.(streamReadTime)
		if at.Sub(last.at) < streamReadDelay {
			break
		}
		delete(filter.byKI, last.key)
		filter.lru.Remove(oldest)
	}
	current := streamReadTime{key: key, at: at}
	if previous := filter.byKI[key]; previous != nil {
		previous.Value = current
		filter.lru.MoveToFront(previous)
		return false
	}
	filter.byKI[key] = filter.lru.PushFront(current)
	return true
}

type duplicateDetector struct {
	task       storage.ScanTask
	seen       map[string]*list.Element
	recent     list.List
	lastKI     string
	noReads    int
	timer      streamReadFilter
	unassigned streamReadFilter
}

func (detector *duplicateDetector) resetContinuity() {
	detector.lastKI = ""
	detector.noReads = 0
	detector.timer = streamReadFilter{}
	detector.unassigned = streamReadFilter{}
}

func (detector *duplicateDetector) observe(event ScanEvent, minNoReads int) (*kiObservation, *models.DuplicateEvent) {
	if event.IsNoRead {
		if detector.lastKI != "" && detector.noReads < math.MaxInt {
			detector.noReads++
		}
		return nil, nil
	}
	noReads := detector.noReads
	detector.noReads = 0
	if event.KI == "" || detector.task.ID == 0 {
		return nil, nil
	}
	previousKI := detector.lastKI
	detector.lastKI = event.KI
	if element := detector.seen[event.KI]; element != nil {
		detector.recent.MoveToFront(element)
		first := element.Value.(*kiObservation)
		var reason, otherKI string
		switch {
		case previousKI != "" && previousKI != event.KI:
			reason, otherKI = models.DuplicateAfterOtherKI, previousKI
		case noReads >= minNoReads:
			reason = models.DuplicateAfterNoReads
		default:
			return nil, nil
		}
		return nil, &models.DuplicateEvent{
			ID: rand.Text(), KI: event.KI, TaskID: detector.task.ID,
			FirstReadAt: first.firstAt, RepeatReadAt: event.Timestamp,
			Reason: reason, MinNoReads: minNoReads, NoReadCount: noReads, OtherKI: otherKI,
			FirstShard: first.firstShard, FirstReadID: first.firstID,
		}
	}
	if detector.seen == nil {
		detector.seen = make(map[string]*list.Element)
	}
	if detector.recent.Len() == duplicateKILimit {
		oldest := detector.recent.Back()
		delete(detector.seen, oldest.Value.(*kiObservation).key)
		detector.recent.Remove(oldest)
	}
	first := &kiObservation{key: event.KI, firstAt: event.Timestamp}
	detector.seen[event.KI] = detector.recent.PushFront(first)
	return first, nil
}

func (manager *ScannerManager) processStreamFrame(config models.ScannerConfig, detector *duplicateDetector, event ScanEvent, minNoReads int) {
	if event.Discontinuity {
		detector.resetContinuity()
		return
	}
	timer := &detector.timer
	var first *kiObservation
	var duplicate *models.DuplicateEvent
	if event.Task.Since.IsZero() {
		detector.noReads = 0
		timer = &detector.unassigned
	} else {
		if detector.task != event.Task {
			*detector = duplicateDetector{task: event.Task}
		}
		first, duplicate = detector.observe(event, minNoReads)
	}
	if event.Code == "" || event.IsNoRead {
		return
	}
	readKey := event.KI
	if readKey == "" {
		readKey = "code:" + event.Code
	}
	var shard string
	if timer.allow(readKey, event.Timestamp) {
		read, file, err := manager.store.RecordStreamRead(config, event.Task.ID, event.Code, event.RawData, event.Timestamp)
		shard = file
		if err != nil {
			slog.Error("Ошибка фиксации чтения сканера", "scanner", config.Name, "err", err)
		} else {
			if first != nil {
				first.firstID, first.firstShard = read.ID, shard
			}
			manager.emitHook(config, event, read, VerdictOK)
		}
	}
	if duplicate != nil {
		if shard == "" {
			shard = manager.store.ActiveScannerShard()
		}
		duplicate.ScannerID, duplicate.LineID = config.ID, config.LineID
		if err := manager.store.RecordDuplicate(shard, *duplicate); err != nil {
			slog.Error("Ошибка записи подозрения на дубль", "id", duplicate.ID, "ki", duplicate.KI,
				"scanner_id", config.ID, "line_id", config.LineID, "task_id", duplicate.TaskID,
				"reason", duplicate.Reason, "shard", shard, "err", err)
		}
	}
}
