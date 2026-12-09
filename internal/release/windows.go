package release

// FreezeWindow is a scheduled freeze (filled in with recurring schedules).
type FreezeWindow struct {
	Name string `json:"name"`
}

func (w *FreezeWindow) normalize(int) error { return nil }
