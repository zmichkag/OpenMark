package models

import (
	"encoding/json"
	"fmt"
	"strings"
)

type DuplicateSettings struct {
	Enabled    bool
	MinNoReads int
}

func (s ScannerConfig) DuplicateSettings() (DuplicateSettings, error) {
	settings := DuplicateSettings{MinNoReads: 3}
	if strings.TrimSpace(s.SettingsJSON) == "" {
		return settings, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s.SettingsJSON), &fields); err != nil {
		return settings, fmt.Errorf("settings_json должен содержать объект: %w", err)
	}
	if value, ok := fields["duplicate_detection_enabled"]; ok {
		if string(value) == "null" || json.Unmarshal(value, &settings.Enabled) != nil {
			return DuplicateSettings{}, fmt.Errorf("duplicate_detection_enabled должен быть логическим значением")
		}
	}
	if value, ok := fields["duplicate_min_noreads"]; ok {
		if string(value) == "null" || json.Unmarshal(value, &settings.MinNoReads) != nil || settings.MinNoReads < 1 {
			return DuplicateSettings{}, fmt.Errorf("duplicate_min_noreads должен быть целым числом не меньше 1")
		}
	}
	return settings, nil
}

// FreeRunDuplicates включает обработку только для корректно настроенного freerun.
func (s ScannerConfig) FreeRunDuplicates() (settings DuplicateSettings, enabled bool) {
	settings, err := s.DuplicateSettings()
	return settings, err == nil && settings.Enabled && s.GetTriggerMode() == TriggerModeFreeRun
}
