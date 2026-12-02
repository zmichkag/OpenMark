package models

import (
	"context"
	"fmt"
)

type ResumeCheckpoint struct {
	Session          string
	Template         string
	LastPrintedIndex int
}

func UnknownQueue(ctx context.Context, driver string) (ResumeCheckpoint, error) {
	if err := ctx.Err(); err != nil {
		return ResumeCheckpoint{}, err
	}
	return ResumeCheckpoint{}, fmt.Errorf("%s: протокол драйвера не подтверждает сохранность очереди; продолжение запрещено", driver)
}
