package bizerba

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"rovnoMark/internal/models"
	"time"
)

type WeightStore interface {
	SaveWeightAndMarkPrinted(taskID, printerID, printerIndex int, weight string) error
	SaveGXNETResponse(printerID int, device string, receivedAt time.Time, cmd, param, queue, payload string, status int) error
	GetActiveTaskByLine(lineID int) (int, error)
	GetPrinterLineMap() (map[int]int, error)
}

func CreateDriver(cfg models.PrinterConfig, store WeightStore) *Driver {
	var bSettings Config

	if len(cfg.Settings) > 0 {
		if err := json.Unmarshal(cfg.Settings, &bSettings); err != nil {
			slog.Error("Bizerba: ошибка парсинга settings_json, применены настройки по умолчанию",
				"printer_id", cfg.ID,
				"printer", cfg.Name,
				"err", err,
			)
		}
	}

	if bSettings.BCSDevice == "" {
		bSettings.BCSDevice = "GLPMax"
	}

	slog.Debug("Bizerba: инициализация драйвера",
		"printer_id", cfg.ID,
		"printer", cfg.Name,
		"bcs_device", bSettings.BCSDevice,
		"serial_field", bSettings.Mapping.SerialField,
		"crypto_field", bSettings.Mapping.CryptoField,
		"gtin_field", bSettings.Mapping.GTINField,
		"static_map_keys", len(bSettings.Mapping.StaticMap),
	)

	profile := Profile{
		Mode:          MarkingMode(bSettings.Mode),
		Conveyor:      bSettings.Conveyor,
		CaptureWeight: bSettings.CaptureWeight,
		RecordGXNET:   bSettings.RecordGXNET,
		Mapping:       bSettings.Mapping,
		RecordResponse: func(resp Response) error {
			if store == nil {
				return nil
			}
			return store.SaveGXNETResponse(
				cfg.ID,
				bSettings.BCSDevice,
				resp.ReceivedAt,
				resp.Command,
				resp.Parameter,
				resp.Queue,
				resp.Payload,
				resp.Status,
			)
		},
		RecordWeight: func(printerIndex int, mark, weight string) error {
			if store == nil {
				return nil
			}
			lineMap, _ := store.GetPrinterLineMap()
			lineID := lineMap[cfg.ID]
			activeTaskID, _ := store.GetActiveTaskByLine(lineID)
			if activeTaskID == 0 {
				return fmt.Errorf("нет активной задачи для линии принтера %d", cfg.ID)
			}
			return store.SaveWeightAndMarkPrinted(activeTaskID, cfg.ID, printerIndex, weight)
		},
	}

	return NewWithProfile(cfg.IP, cfg.Port, bSettings.BCSDevice, profile)
}
