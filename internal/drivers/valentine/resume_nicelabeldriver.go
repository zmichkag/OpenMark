package valentine

import (
	"context"
	"rovnoMark/internal/models"
)

// Fail closed: counters or a live socket alone do not prove queue continuity.
func (d *NiceLabelDriver) PauseCheckpoint(ctx context.Context) (models.ResumeCheckpoint, error) {
	return models.UnknownQueue(ctx, "valentine/NiceLabelDriver")
}
func (d *NiceLabelDriver) VerifyResume(ctx context.Context, _ models.ResumeCheckpoint) (models.ResumeCheckpoint, error) {
	return models.UnknownQueue(ctx, "valentine/NiceLabelDriver")
}
