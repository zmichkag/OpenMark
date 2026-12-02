package markem_async

import (
	"context"
	"rovnoMark/internal/models"
)

// Fail closed: counters or a live socket alone do not prove queue continuity.
func (d *Driver) PauseCheckpoint(ctx context.Context) (models.ResumeCheckpoint, error) {
	return models.UnknownQueue(ctx, "markem_async/Driver")
}
func (d *Driver) VerifyResume(ctx context.Context, _ models.ResumeCheckpoint) (models.ResumeCheckpoint, error) {
	return models.UnknownQueue(ctx, "markem_async/Driver")
}
