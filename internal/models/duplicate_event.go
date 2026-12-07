package models

import "time"

const (
	DuplicateAfterNoReads = "consecutive_noreads"
	DuplicateAfterOtherKI = "other_ki"
)

type DuplicateEvent struct {
	ID           string    `json:"id"`
	KI           string    `json:"ki"`
	ScannerID    int       `json:"scanner_id"`
	LineID       int       `json:"line_id"`
	TaskID       int       `json:"task_id"`
	FirstReadAt  time.Time `json:"first_read_at"`
	RepeatReadAt time.Time `json:"repeat_read_at"`
	Reason       string    `json:"reason"`
	MinNoReads   int       `json:"min_noreads"`
	NoReadCount  int       `json:"noread_count"`
	OtherKI      string    `json:"other_ki,omitempty"`
	FirstShard   string    `json:"first_shard,omitempty"`
	FirstReadID  int       `json:"first_read_id,omitempty"`
	Status       string    `json:"status"`
}
