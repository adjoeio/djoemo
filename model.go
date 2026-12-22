package djoemo

type Model struct {
	Version   uint
	CreatedAt *DjoemoTime
	UpdatedAt *DjoemoTime
}

func (m *Model) GetVersion() uint { return m.Version }
func (m *Model) IncreaseVersion() { m.Version++ }
func (m *Model) InitCreatedAt() {
	if m.CreatedAt == nil {
		now := Now()
		m.CreatedAt = &now
	}
}
func (m *Model) InitUpdatedAt() { now := Now(); m.UpdatedAt = &now }
