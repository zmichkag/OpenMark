package videojet

import (
	"context"
	"fmt"
	"rovnoMark/internal/models"
	"strconv"
	"strings"
	"time"
)

func (d *Driver) PauseCheckpoint(ctx context.Context) (models.ResumeCheckpoint, error) {
	return d.queueCheckpoint(ctx)
}
func (d *Driver) VerifyResume(ctx context.Context, previous models.ResumeCheckpoint) (models.ResumeCheckpoint, error) {
	cp, err := d.queueCheckpoint(ctx)
	if err == nil && (cp.Session != previous.Session || cp.Template != previous.Template || cp.LastPrintedIndex < previous.LastPrintedIndex) {
		return cp, fmt.Errorf("сессия, шаблон или индекс печати изменились")
	}
	return cp, err
}
func (d *Driver) QueueContinuityError() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.serialization {
		return nil
	}
	if !d.sessionValid || d.conn == nil || d.generation != d.sessionConnection {
		return fmt.Errorf("Videojet: исходная сессия сериализации утрачена")
	}
	return nil
}

func (d *Driver) queueCheckpoint(ctx context.Context) (cp models.ResumeCheckpoint, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	defer func() {
		if err != nil {
			d.sessionValid = false
		}
	}()
	if err = ctx.Err(); err != nil {
		return
	}
	if !d.sessionValid || d.conn == nil || d.generation != d.sessionConnection {
		return cp, fmt.Errorf("Videojet: исходная сессия неизвестна; переподключение при проверке запрещено")
	}
	if deadline, ok := ctx.Deadline(); ok {
		d.probeDeadline = deadline
	}
	defer func() { d.probeDeadline = time.Time{} }()
	read := func(cmd string) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return d.sendRawLocked(cmd)
	}
	integer := func(cmd string) (int, error) {
		raw, e := read(cmd)
		if e != nil {
			return 0, e
		}
		p := strings.Split(raw, "|")
		if len(p) < 2 || p[0] != cmd {
			return 0, fmt.Errorf("неверный ответ %s: %q", cmd, raw)
		}
		n, e := strconv.Atoi(strings.TrimSpace(p[1]))
		if e != nil || n < 0 {
			return 0, fmt.Errorf("неверное значение %s: %q", cmd, raw)
		}
		return n, nil
	}
	raw, err := read("GST")
	if err != nil {
		return cp, err
	}
	status := strings.Split(raw, "|")
	if len(status) < 5 || status[0] != "GST" || (status[1] != "2" && status[1] != "3" && status[1] != "4") || status[2] != "0" || strings.TrimSpace(status[3]) == "" {
		return cp, fmt.Errorf("Videojet не готов или ответ GST недостоверен")
	}
	for attempt := 0; attempt < 3; attempt++ {
		before, e := integer("SLR")
		if e != nil {
			return cp, e
		}
		queued, e := integer("SRC")
		if e != nil {
			return cp, e
		}
		after, e := integer("SLR")
		if e != nil {
			return cp, e
		}
		if before != after {
			continue
		}
		if queued > 1000 || after > d.lastSent || after < d.lastObserved {
			return cp, fmt.Errorf("Videojet: остаток очереди не совпадает с отправленными индексами")
		}
		if queued != d.lastSent-after {
			continue
		}
		d.lastObserved = after
		if !d.sessionValid || d.generation != d.sessionConnection {
			return cp, fmt.Errorf("сессия изменилась во время проверки")
		}
		return models.ResumeCheckpoint{Session: fmt.Sprintf("videojet:%d:%d", d.session, d.generation), Template: strings.TrimSpace(status[3]), LastPrintedIndex: after}, nil
	}
	return cp, fmt.Errorf("Videojet: не удалось получить согласованный снимок очереди")
}
