package core

import (
	"encoding/json"
	"fmt"
	"rovnoMark/internal/models"
)

func (tp *TaskProcessor) sendBatch(lineID, taskID int, cfg models.PrinterConfig, single bool, maxLoad int) error {
	return tp.withLineFeed(lineID, taskID, func() error {
		p := tp.Manager.GetPrinter(cfg.ID)
		if p == nil {
			return fmt.Errorf("принтер %d недоступен", cfg.ID)
		}
		free, err := p.GetBufferFreeSpace()
		if err != nil {
			return err
		}
		if free <= 0 {
			return nil
		}
		if free > maxLoad {
			free = maxLoad
		}
		var codes []models.TaskCode
		if single {
			codes, err = tp.Store.FetchAndAssignCodes(taskID, cfg.ID, free)
		} else {
			codes, err = tp.Store.FetchAndAssignCodesAlternating(taskID, cfg.ID, cfg.Role, free)
		}
		if err != nil {
			return err
		}
		if len(codes) == 0 {
			return nil
		}
		field, err := tp.Store.GetTaskDynamicField(taskID)
		if err != nil {
			return err
		}
		if field == "" {
			field = "DATAMATRIX"
		}
		var static map[string]string
		if cfg.DriverType == "videojet" {
			raw, err := tp.Store.GetTaskStaticFieldsJSON(taskID)
			if err != nil {
				return err
			}
			if raw != "" {
				if err := json.Unmarshal([]byte(raw), &static); err != nil {
					return err
				}
			}
		}
		payloads := make([]string, 0, len(codes))
		sourceField := field
		for _, code := range codes {
			if cfg.DriverType == "videojet" {
				fields, payload := PrepareDynamicPipeline(sourceField, static, code.Code)
				field = fields
				payloads = append(payloads, payload)
			} else {
				payloads = append(payloads, code.Code)
			}
		}
		loaded, sendErr := p.PrintBatchIndexed(field, codes[0].PrinterIndex, payloads)
		if err := tp.Store.RecordDeliveryResult(taskID, cfg.ID, codes, loaded); err != nil {
			return err
		}
		if sendErr != nil {
			return sendErr
		}
		if loaded != len(codes) {
			return fmt.Errorf("принтер %d принял %d из %d кодов", cfg.ID, loaded, len(codes))
		}
		return nil
	})
}
