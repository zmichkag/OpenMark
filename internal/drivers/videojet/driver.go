package videojet

import (
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Driver struct {
	Address           string
	Port              int
	Timeout           time.Duration
	mu                sync.Mutex
	currstate         string
	CurTemplate       string
	conn              net.Conn
	generation        uint64
	session           uint64
	sessionConnection uint64
	sessionValid      bool
	serialization     bool
	lastSent          int
	lastObserved      int
	probeDeadline     time.Time
}

func (d *Driver) PrintTemplate(template string, fields map[string]string) error {
	//TODO implement me
	panic("implement me")
}

// sendRaw — низкоуровневый обмен данными
func (d *Driver) sendRaw(cmd string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sendRawLocked(cmd)
}

func (d *Driver) sendRawLocked(cmd string) (string, error) {

	// 1. Если соединения нет, создаем его (один раз!)
	if d.conn == nil {
		if d.serialization && d.session > 0 {
			return "", fmt.Errorf("исходная сессия Videojet потеряна; автоматическое переподключение запрещено")
		}
		address := net.JoinHostPort(d.Address, strconv.Itoa(d.Port))
		conn, err := net.DialTimeout("tcp", address, d.Timeout)
		if err != nil {
			slog.Error("VIDEOJET Connect Error", "ip", d.Address, "err", err)
			return "", err
		}
		d.conn = conn
		d.generation++
		d.sessionValid = false

		// При новом подключении "чистим горло" парсеру
		d.conn.Write([]byte("\r"))
		time.Sleep(10 * time.Millisecond)
	}

	deadline := time.Now().Add(d.Timeout)
	if !d.probeDeadline.IsZero() && d.probeDeadline.Before(deadline) {
		deadline = d.probeDeadline
	}
	d.conn.SetDeadline(deadline)

	slog.Debug("VIDEOJET IO Out", "ip", d.Address, "cmd", cmd)

	// 2. Отправляем саму команду
	payload := []byte(cmd + "\r")
	n, err := d.conn.Write(payload)
	if err != nil || n != len(payload) {
		d.conn.Close()
		d.conn = nil // Сбрасываем соединение при ошибке
		d.sessionValid = false
		if err == nil {
			err = io.ErrShortWrite
		}
		return "", err
	}

	// 3. Читаем ответ побайтно (как sock.recv(1) в Python)
	var reply []byte
	buf := make([]byte, 1)
	for {
		_, err := d.conn.Read(buf)
		if err != nil {
			d.conn.Close()
			d.conn = nil // При таймауте закроем сокет, в следующий раз переподключится
			d.sessionValid = false
			return "", err
		}

		if buf[0] == '\r' {
			// Если дошли до \r, но ничего не прочитали (эхо пустого сброса) — читаем дальше
			if len(reply) == 0 {
				continue
			}
			break // Конец ответа
		}

		if buf[0] != '\n' { // Игнорируем \n
			reply = append(reply, buf[0])
		}
	}

	cleanReply := strings.TrimSpace(string(reply))
	slog.Debug("VIDEOJET IO In", "ip", d.Address, "cmd", cmd, "resp", cleanReply)

	return cleanReply, nil
}

// InitSession
func (d *Driver) InitSession(compositeFields string, maxQueue int, staticFields map[string]string) error {
	d.mu.Lock()
	d.sessionValid = false
	d.serialization = false
	d.mu.Unlock()
	slog.Info("VIDEOJET: Инициализация динамической сессии", "fields", compositeFields, "max_queue", maxQueue)

	// 1. Очищаем старый буфер сериализации
	if reply, err := d.sendRaw("SCB"); err != nil || strings.Contains(reply, "ERR") {
		return fmt.Errorf("SCB failed: %v", err)
	}
	d.mu.Lock()
	generation := d.generation
	d.mu.Unlock()

	// 2. Устанавливаем лимит записей в очереди
	if reply, err := d.sendRaw(fmt.Sprintf("SMR|%d|", maxQueue)); err != nil || strings.Contains(reply, "ERR") {
		return fmt.Errorf("SMR failed: %v", err)
	}

	// 3. Формируем команду SHO из составной строки полей
	// Заменяем наш внутренний разделитель ";" на протокольный "|"
	protocolFields := strings.ReplaceAll(compositeFields, ";", "|")
	cmdSHO := fmt.Sprintf("SHO|%s|", protocolFields)

	resp, err := d.sendRaw(cmdSHO)
	if err != nil {
		return fmt.Errorf("ошибка сокета при отправке SHO: %v", err)
	}
	if strings.Contains(resp, "ERR") {
		return fmt.Errorf("принтер отклонил SHO (%s): %s", cmdSHO, resp)
	}

	// 4. Сбрасываем внутренний указатель принтера
	//if _, err := d.sendRaw("SID|0|0|"); err != nil {
	//	return fmt.Errorf("ошибка сброса SID: %v", err)
	//}

	d.mu.Lock()
	defer d.mu.Unlock()
	if generation != d.generation || d.conn == nil {
		return fmt.Errorf("соединение изменилось при инициализации")
	}
	d.session++
	d.sessionConnection = generation
	d.lastSent = 0
	d.lastObserved = 0
	d.sessionValid = true
	d.serialization = true
	return nil
}

// UpdateStaticFields обновляет статические поля в режиме сериализации (команда SCF)
func (d *Driver) UpdateStaticFields(fields map[string]string) error {
	if len(fields) == 0 {
		return nil
	}

	var sb strings.Builder
	sb.WriteString("SCF")
	for name, value := range fields {
		cleanValue := strings.ReplaceAll(value, "|", "")
		sb.WriteString(fmt.Sprintf("|%s=%s", name, cleanValue))
	}
	sb.WriteString("|")

	resp, err := d.sendRaw(sb.String())
	if err != nil {
		slog.Error("VIDEOJET SCF Failed", "ip", d.Address, "err", err)
		return err
	}
	slog.Debug("VIDEOJET", "ip", d.Address, "SCF Reply", resp)

	if strings.Contains(resp, "ERR") {
		slog.Warn("VIDEOJET SCF Rejected", "ip", d.Address, "resp", resp, "fields", fields)
		return fmt.Errorf("принтер отклонил SCF: %s", resp)
	}

	slog.Info("VIDEOJET Static Updated", "ip", d.Address, "count", len(fields))
	return nil
}

func (d *Driver) ClearQueue() error {
	d.mu.Lock()
	d.sessionValid = false
	d.serialization = false
	d.mu.Unlock()
	reply, err := d.sendRaw("SCB") // Очищает все элементы очереди
	if err == nil && strings.Contains(reply, "ERR") {
		return fmt.Errorf("SCB rejected: %s", reply)
	}
	return err
}

// GetBufferFreeSpace возвращает количество свободных слотов для записей
func (d *Driver) GetBufferFreeSpace() (int, error) {
	// SGM на Videojet константен (1000 записей). Запрашиваем только реальную очередь (SRC).
	rawBusy, err := d.sendRaw("SRC")
	if err != nil {
		return 0, fmt.Errorf("ошибка SRC: %v", err)
	}

	parts := strings.Split(rawBusy, "|")
	if len(parts) < 2 || parts[0] != "SRC" {
		// Если прилетело не эхо команды SRC — сбрасываем сокет, чтобы вылечить десинхрон!
		d.mu.Lock()
		if d.conn != nil {
			d.conn.Close()
			d.conn = nil
		}
		d.mu.Unlock()
		return 0, fmt.Errorf("десинхронизация сокета: ожидали SRC, получили %q", rawBusy)
	}

	busyRecords, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil {
		return 0, fmt.Errorf("ошибка парсинга SRC: %v", err)
	}

	freeSpace := 1000 - busyRecords
	if freeSpace < 0 {
		freeSpace = 0
	}

	return freeSpace, nil
}

func New(ip string, port int) *Driver {
	return &Driver{
		Address: ip,
		Port:    port,
		Timeout: 3 * time.Second,
	}
}

// GetStatus запрашивает GST и разбирает состояние
func (d *Driver) GetStatus() (string, error) {
	raw, err := d.sendRaw("GST")
	if err != nil {
		return "", err
	}

	d.mu.Lock()
	d.currstate = raw
	d.mu.Unlock()
	parts := strings.Split(raw, "|")
	if len(parts) < 2 {
		return "ОШИБКА ПРОТОКОЛА", fmt.Errorf("неверный ответ GST: %q", raw)
	}

	stateCode := parts[1]
	errorCode := ""
	if len(parts) > 2 {
		errorCode = parts[2]
	}

	// Если есть ошибка в статусе — логируем это как Warn
	if errorCode != "0" && errorCode != "" {
		slog.Warn("VIDEOJET Device Warning", "ip", d.Address, "state", stateCode, "error_code", errorCode)
		return "ОШИБКА", fmt.Errorf("Videojet: код ошибки %s", errorCode)
	}

	switch stateCode {
	case "0":
		return "ВЫКЛЮЧЕН", nil
	case "1":
		return "НЕ ГОТОВ", nil
	case "2":
		return "ГОТОВ", nil
	case "3":
		return "ПЕЧАТЬ", nil
	case "4":
		return "ГОТОВ", nil
	default:
		return "НЕИЗВЕСТНО", nil
	}
}

// GetQueueCapacity запрашивает QSZ (Queue Size) [cite: 673]
func (d *Driver) GetQueueCapacity(queueName string) (string, error) {
	//raw, err := d.sendRaw("QSZ")
	//if err != nil {
	//	return "", err
	//}
	//slog.Debug("VIDEOJET IO",
	//	"ip", d.Address,
	//	"reply", raw,
	//)
	//// Ответ: QSZ | <nn> | <s> | [cite: 678]
	//parts := strings.Split(raw, "|")
	//if len(parts) >= 2 {
	//	return strings.TrimSpace(parts[1]), nil
	//}
	return "0", nil
}

func (d *Driver) GetRemainingRibbon() (string, error) {
	raw, err := d.sendRaw("GCL")
	if err != nil {
		return "", err
	}
	slog.Debug("VIDEOJET IO",
		"ip", d.Address,
		"reply", raw,
	)
	parts := strings.Split(raw, "|")
	if len(parts) >= 2 {
		return strings.TrimSpace(parts[1]), nil
	}
	return strings.TrimSpace(parts[1]), nil
}

// SelectTemplate поддерживает опциональную передачу статических полей (Job with Data)
func (d *Driver) SelectTemplate(name string, fields map[string]string) error {
	d.mu.Lock()
	d.sessionValid = false
	d.serialization = false
	d.mu.Unlock()
	var sb strings.Builder
	sb.WriteString("SEL|")
	sb.WriteString(name)
	sb.WriteString("|")

	// Если поля переданы, добавляем их прямо в команду SEL
	for k, v := range fields {
		cleanValue := strings.ReplaceAll(v, "|", "")
		sb.WriteString(fmt.Sprintf("%s=%s|", k, cleanValue))
	}

	res, err := d.sendRaw(sb.String())
	if err != nil || strings.Contains(res, "ERR") {
		return fmt.Errorf("ошибка выбора макета %s: %s", name, res)
	}
	return nil
}

func (d *Driver) GetPrintSpeed() (string, error) {
	return "N/A", nil
}

func (d *Driver) GetCurrentPrintCount() (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.currstate == "" {
		return "0", nil
	}

	parts := strings.Split(d.currstate, "|")
	if len(parts) < 5 {
		return "0", nil
	}

	return strings.TrimSpace(parts[4]), nil
}

func (d *Driver) GetCurrentTemplate() (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.currstate == "" {
		return "0", nil
	}

	parts := strings.Split(d.currstate, "|")
	if len(parts) < 5 {
		return "0", nil
	}

	return strings.TrimSpace(parts[3]), nil
}

// GetTemplateFields запрашивает список переменных в указанном макете
func (d *Driver) GetTemplateFields(templateName string) ([]string, error) {
	// Формируем команду GJF (Get Job Fields)
	cmd := fmt.Sprintf("GJF|%s|", templateName)
	raw, err := d.sendRaw(cmd)
	if err != nil {
		return nil, err
	}

	// Ожидаемый ответ принтера: GJF|<JobName>|<Field1>|<Field2>|...|
	if strings.HasPrefix(raw, "ERR") {
		return nil, fmt.Errorf("принтер вернул ошибку на запрос полей макета %s: %s", templateName, raw)
	}

	parts := strings.Split(raw, "|")
	var fields []string

	// parts[0] == "GJF", parts[1] == templateName
	// Сами переменные начинаются с индекса 2. Последний элемент может быть пустым из-за финального "|"
	for i := 2; i < len(parts); i++ {
		field := strings.TrimSpace(parts[i])
		if field != "" {
			fields = append(fields, field)
		}
	}

	return fields, nil
}

// GetLastPrintedIndex запрашивает последний напечатанный индекс (команда SLR)
func (d *Driver) GetLastPrintedIndex() (int, error) {
	// Отправляем команду SLR
	raw, err := d.sendRaw("SLR")
	if err != nil {
		return 0, err
	}

	// Ожидаемый ответ: SLR|<index>|
	parts := strings.Split(raw, "|")
	if len(parts) >= 2 {
		indexStr := strings.TrimSpace(parts[1])
		if indexStr == "" {
			return 0, nil // Буфер пуст или еще ничего не напечатано
		}

		idx, err := strconv.Atoi(indexStr)
		if err != nil {
			return 0, fmt.Errorf("ошибка парсинга индекса %q: %v", indexStr, err)
		}
		return idx, nil
	}

	// Если принтер вернул ошибку выполнения (default failure response)
	return 0, fmt.Errorf("неизвестный ответ на команду SLR: %s", raw)
}

// GetTemplates запрашивает список шаблонов из памяти принтера
func (d *Driver) GetTemplates() ([]string, error) {
	// Команда GJL (Job List) запрашивает список доступных макетов
	raw, err := d.sendRaw("GJL")
	if err != nil {
		return nil, err
	}

	parts := strings.Split(raw, "|")
	var templates []string
	log.Printf("[VIDEOJET %s] >: %v", d.Address, raw)

	// Начинаем с индекса 1, так как parts[0] — это эхо команды "JLI"
	for i := 1; i < len(parts); i++ {
		name := strings.TrimSpace(parts[i])
		if name != "" && name != "ERR" {
			templates = append(templates, name)
		}
	}

	if len(templates) == 0 {
		return nil, fmt.Errorf("шаблоны не найдены или принтер вернул ошибку: %s", raw)
	}

	return templates, nil
}

// PrintBatchIndexed отправляет пачку данных с жесткой привязкой к индексам.
func (d *Driver) PrintBatchIndexed(compositeFields string, startIndex int, codes []string) (int, error) {
	slog.Info("VIDEOJET: Загрузка пачки SID", "ip", d.Address, "count", len(codes), "start_idx", startIndex)

	successCount := 0
	for i, payload := range codes {
		// Подготовка GS1-разделителя (замена <GS> или \x1d на ASCII 29)
		cleanPayload := strings.ReplaceAll(payload, "<GS>", "~d029")
		if !strings.HasPrefix(cleanPayload, "~1") {
			cleanPayload = "~1" + cleanPayload
		}

		// 4. Формируем команду и отправляем в сокет
		currIdx := startIndex + i
		cmdSID := fmt.Sprintf("SID|%d|%s|", currIdx, cleanPayload)

		resp, err := d.sendRaw(cmdSID)
		if err != nil || strings.Contains(resp, "ERR") {
			slog.Warn("VIDEOJET: Ошибка загрузки записи SID", "idx", currIdx, "payload", cleanPayload, "err", err, "resp", resp)
			if err != nil {
				return successCount, fmt.Errorf("SID index %d delivery result unknown: %w", currIdx, err)
			}
			return successCount, fmt.Errorf("SID index %d rejected: %s", currIdx, resp)
		}
		successCount++
		d.mu.Lock()
		if currIdx != d.lastSent+1 {
			d.sessionValid = false
		}
		d.lastSent = currIdx
		d.mu.Unlock()
	}

	slog.Info("VIDEOJET: Пачка успешно загружена", "ip", d.Address, "loaded", successCount, "total", len(codes))
	return successCount, nil
}

func (d *Driver) GetTotalPrints() (int64, error) {
	countStr, err := d.GetCurrentPrintCount()
	if err != nil {
		return 0, err
	}
	val, _ := strconv.ParseInt(countStr, 10, 64)
	return val, nil
}
