package bizerba

// SetSendGuard controls each transfer from the software queue to equipment.
// It preserves the active mark and pending queue and does not stop receipt of
// print confirmations. The permit must remain held through both field writes.
func (d *Driver) SetSendGuard(guard func() (release func(), allowed bool)) {
	d.mu.Lock()
	d.sendGuard = guard
	d.mu.Unlock()
}

func (d *Driver) SetSendFailureHandler(failed func(error)) {
	d.mu.Lock()
	d.sendFailure = failed
	d.mu.Unlock()
}
