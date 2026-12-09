package release

import (
	"testing"
	"time"
)

func mustWindow(t *testing.T, w FreezeWindow) FreezeWindow {
	t.Helper()
	if err := w.normalize(0); err != nil {
		t.Fatal(err)
	}
	return w
}

func TestFreezeWindowOccurrences(t *testing.T) {
	london, _ := time.LoadLocation("Europe/London")
	at := func(s string) time.Time {
		tm, err := time.ParseInLocation("2006-01-02 15:04", s, london)
		if err != nil {
			t.Fatal(err)
		}
		return tm
	}
	weekend := mustWindow(t, FreezeWindow{Name: "weekend", Start: "Fri 16:00", End: "Mon 08:00", Timezone: "Europe/London"})
	nightly := mustWindow(t, FreezeWindow{Name: "nightly", Start: "18:00", End: "08:00", Timezone: "Europe/London"})
	xmas := mustWindow(t, FreezeWindow{Name: "xmas", From: "2026-12-24 00:00", Until: "2027-01-02 09:00", Timezone: "Europe/London"})

	tests := []struct {
		w          FreezeWindow
		now        string
		start, end string
		active     bool
	}{
		// 2026-12-11 is a Friday.
		{weekend, "2026-12-11 15:59", "2026-12-11 16:00", "2026-12-14 08:00", false},
		{weekend, "2026-12-11 16:00", "2026-12-11 16:00", "2026-12-14 08:00", true},
		{weekend, "2026-12-13 23:00", "2026-12-11 16:00", "2026-12-14 08:00", true},
		{weekend, "2026-12-14 08:00", "2026-12-18 16:00", "2026-12-21 08:00", false},
		// Across the end of British Summer Time (2026-10-25): wall clock holds.
		{weekend, "2026-10-24 12:00", "2026-10-23 16:00", "2026-10-26 08:00", true},
		{nightly, "2026-12-09 07:00", "2026-12-08 18:00", "2026-12-09 08:00", true},
		{nightly, "2026-12-09 12:00", "2026-12-09 18:00", "2026-12-10 08:00", false},
		{xmas, "2026-12-01 00:00", "2026-12-24 00:00", "2027-01-02 09:00", false},
		{xmas, "2026-12-25 10:00", "2026-12-24 00:00", "2027-01-02 09:00", true},
	}
	for _, tt := range tests {
		start, end, active, ok := tt.w.Occurrence(at(tt.now))
		if !ok || !start.Equal(at(tt.start)) || !end.Equal(at(tt.end)) || active != tt.active {
			t.Errorf("%s at %s = %v %v active=%v ok=%v, want %s %s active=%v", tt.w.Name, tt.now, start, end, active, ok, tt.start, tt.end, tt.active)
		}
	}
	if _, _, _, ok := xmas.Occurrence(at("2027-01-02 09:00")); ok {
		t.Error("a one-off window that ended has no occurrence")
	}

	for _, bad := range []FreezeWindow{
		{Start: "Fri 16:00"},
		{Start: "Fri 16:00", End: "08:00"},
		{Start: "Fry 16:00", End: "Mon 08:00"},
		{Start: "Fri 16:00", End: "Mon 08:00", From: "2026-12-24", Until: "2026-12-25"},
		{From: "2026-12-25", Until: "2026-12-24"},
		{Start: "18:00", End: "08:00", Timezone: "Mars/Olympus"},
		{},
	} {
		if err := bad.normalize(0); err == nil {
			t.Errorf("%+v: want an error", bad)
		}
	}
}

func TestFormatDuration(t *testing.T) {
	for d, want := range map[time.Duration]string{
		10 * time.Second:                  "10s",
		time.Minute:                       "1m",
		70 * time.Second:                  "1m10s",
		3*time.Minute + 10*time.Second:    "3m10s",
		time.Hour:                         "1h",
		2*time.Hour + 10*time.Minute:      "2h10m",
		2*time.Hour + 25*time.Minute + 40: "2h25m",
		50 * time.Hour:                    "2d",
	} {
		if got := FormatDuration(d); got != want {
			t.Errorf("FormatDuration(%v) = %q, want %q", d, got, want)
		}
	}
}
