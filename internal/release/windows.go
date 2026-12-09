package release

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

// FreezeWindow is a scheduled freeze: clusters are frozen automatically for
// its occurrences, either recurring (weekly "Fri 16:00" to "Mon 08:00", or
// daily "18:00" to "08:00") or one-off (from/until, e.g. a holiday).
type FreezeWindow struct {
	Name   string `json:"name"`
	Reason string `json:"reason,omitempty"`
	// Clusters and Tiers select the clusters frozen (glob patterns); both
	// empty select every cluster.
	Clusters []string `json:"clusters,omitempty"`
	Tiers    []string `json:"tiers,omitempty"`
	// Namespaces limits the freeze to these namespaces (glob patterns).
	Namespaces []string `json:"namespaces,omitempty"`
	// Timezone is the IANA zone the times are in (default UTC).
	Timezone string `json:"timezone,omitempty"`
	// Start and End make a recurring window: "Fri 16:00" to "Mon 08:00"
	// weekly, or "18:00" to "08:00" daily.
	Start string `json:"start,omitempty"`
	End   string `json:"end,omitempty"`
	// From and Until make a one-off window: "2026-12-24 00:00" or RFC 3339.
	From  string `json:"from,omitempty"`
	Until string `json:"until,omitempty"`

	loc                 *time.Location
	startDay, endDay    int // weekday, or -1 for a daily window
	startMin, endMin    int // minutes after midnight
	fromTime, untilTime time.Time
}

var weekdays = map[string]time.Weekday{
	"sun": time.Sunday, "mon": time.Monday, "tue": time.Tuesday, "wed": time.Wednesday,
	"thu": time.Thursday, "fri": time.Friday, "sat": time.Saturday,
}

// parseWhen parses "Fri 16:00" (weekday, minute) or "16:00" (-1, minute).
func parseWhen(s string) (int, int, error) {
	f := strings.Fields(strings.TrimSpace(s))
	day := -1
	if len(f) == 2 {
		d, ok := weekdays[strings.ToLower(f[0])[:min(3, len(f[0]))]]
		if !ok {
			return 0, 0, fmt.Errorf("unknown weekday %q", f[0])
		}
		day, f = int(d), f[1:]
	}
	if len(f) != 1 {
		return 0, 0, fmt.Errorf("want \"Fri 16:00\" or \"16:00\", got %q", s)
	}
	t, err := time.Parse("15:04", f[0])
	if err != nil {
		return 0, 0, fmt.Errorf("bad time %q: want HH:MM", f[0])
	}
	return day, t.Hour()*60 + t.Minute(), nil
}

func parseInstant(s string, loc *time.Location) (time.Time, error) {
	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, strings.TrimSpace(s), loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("bad time %q: want \"2006-01-02 15:04\" or RFC 3339", s)
}

func (w *FreezeWindow) normalize(i int) error {
	if w.Name == "" {
		w.Name = fmt.Sprintf("window-%d", i+1)
	}
	loc, err := time.LoadLocation(cmp.Or(w.Timezone, "UTC"))
	if err != nil {
		return fmt.Errorf("freeze window %s: timezone: %w", w.Name, err)
	}
	w.loc = loc
	recurring, oneOff := w.Start != "" || w.End != "", w.From != "" || w.Until != ""
	switch {
	case recurring && oneOff:
		return fmt.Errorf("freeze window %s: use start/end or from/until, not both", w.Name)
	case recurring:
		if w.Start == "" || w.End == "" {
			return fmt.Errorf("freeze window %s: needs both start and end", w.Name)
		}
		if w.startDay, w.startMin, err = parseWhen(w.Start); err != nil {
			return fmt.Errorf("freeze window %s: start: %w", w.Name, err)
		}
		if w.endDay, w.endMin, err = parseWhen(w.End); err != nil {
			return fmt.Errorf("freeze window %s: end: %w", w.Name, err)
		}
		if (w.startDay < 0) != (w.endDay < 0) {
			return fmt.Errorf("freeze window %s: give a weekday on both start and end, or on neither", w.Name)
		}
		if w.startDay == w.endDay && w.startMin == w.endMin {
			return fmt.Errorf("freeze window %s: start and end are the same", w.Name)
		}
	case oneOff:
		if w.From == "" || w.Until == "" {
			return fmt.Errorf("freeze window %s: needs both from and until", w.Name)
		}
		if w.fromTime, err = parseInstant(w.From, loc); err != nil {
			return fmt.Errorf("freeze window %s: from: %w", w.Name, err)
		}
		if w.untilTime, err = parseInstant(w.Until, loc); err != nil {
			return fmt.Errorf("freeze window %s: until: %w", w.Name, err)
		}
		if !w.untilTime.After(w.fromTime) {
			return fmt.Errorf("freeze window %s: until must be after from", w.Name)
		}
	default:
		return fmt.Errorf("freeze window %s: needs start/end (recurring) or from/until (one-off)", w.Name)
	}
	return nil
}

// Recurring reports whether the window repeats.
func (w FreezeWindow) Recurring() bool { return w.From == "" }

// Schedule describes when the window is, e.g. "Fri 16:00 → Mon 08:00
// (Europe/London)".
func (w FreezeWindow) Schedule() string {
	if w.Recurring() {
		every := "weekly"
		if w.startDay < 0 {
			every = "daily"
		}
		return fmt.Sprintf("%s → %s %s (%s)", w.Start, w.End, every, cmp.Or(w.Timezone, "UTC"))
	}
	return fmt.Sprintf("%s → %s (%s)", w.From, w.Until, cmp.Or(w.Timezone, "UTC"))
}

// AppliesTo reports whether the window freezes a cluster.
func (w FreezeWindow) AppliesTo(clusterName, tier string) bool {
	if len(w.Clusters) == 0 && len(w.Tiers) == 0 {
		return true
	}
	return matchAny(w.Clusters, clusterName) || matchAny(w.Tiers, tier)
}

func matchAny(patterns []string, s string) bool {
	for _, p := range patterns {
		if ok, _ := path.Match(p, s); ok || strings.EqualFold(p, s) {
			return true
		}
	}
	return false
}

// occurrence returns the occurrence of a recurring window that starts on
// the day of t (in the window's zone).
func (w FreezeWindow) occurrence(day time.Time) (time.Time, time.Time) {
	y, m, d := day.Date()
	start := time.Date(y, m, d, w.startMin/60, w.startMin%60, 0, 0, w.loc)
	days := 0
	if w.startDay >= 0 {
		days = (w.endDay - w.startDay + 7) % 7
		if days == 0 && w.endMin <= w.startMin {
			days = 7
		}
	} else if w.endMin <= w.startMin {
		days = 1
	}
	end := time.Date(y, m, d+days, w.endMin/60, w.endMin%60, 0, 0, w.loc)
	return start, end
}

// Occurrence returns the occurrence active at now, or else the next one.
// ok is false when there is none (a one-off window that ended).
func (w FreezeWindow) Occurrence(now time.Time) (start, end time.Time, active, ok bool) {
	if w.loc == nil {
		return time.Time{}, time.Time{}, false, false
	}
	if !w.Recurring() {
		if !now.Before(w.untilTime) {
			return time.Time{}, time.Time{}, false, false
		}
		return w.fromTime, w.untilTime, !now.Before(w.fromTime), true
	}
	local := now.In(w.loc)
	// An active occurrence started at most 8 days ago; the next one starts
	// within 8 days.
	for k := -8; k <= 8; k++ {
		day := local.AddDate(0, 0, k)
		if w.startDay >= 0 && int(day.Weekday()) != w.startDay {
			continue
		}
		s, e := w.occurrence(day)
		if !now.Before(e) {
			continue
		}
		return s, e, !now.Before(s), true
	}
	return time.Time{}, time.Time{}, false, false
}

// WindowStatus is a freeze window as it applies now.
type WindowStatus struct {
	Window   FreezeWindow
	Clusters []string // the clusters it freezes
	Start    time.Time
	End      time.Time
	Active   bool
	// Suppressed lists clusters someone unfroze during this occurrence.
	Suppressed []string
}

// Windows returns the freeze windows with their active or next occurrence,
// active and soonest first.
func (s *Service) Windows(ctx context.Context) []WindowStatus {
	now := s.now()
	sup := s.suppressed(ctx)
	var out []WindowStatus
	for _, w := range s.Policy.FreezeWindows {
		start, end, active, ok := w.Occurrence(now)
		if !ok {
			continue
		}
		ws := WindowStatus{Window: w, Start: start, End: end, Active: active}
		for _, info := range s.Clusters.Clusters() {
			if w.AppliesTo(info.Name, info.Tier) {
				ws.Clusters = append(ws.Clusters, info.Name)
				if active && sup[suppressKey(info.Name, w.Name)] == start.Unix() {
					ws.Suppressed = append(ws.Suppressed, info.Name)
				}
			}
		}
		out = append(out, ws)
	}
	slices.SortStableFunc(out, func(a, b WindowStatus) int {
		if a.Active != b.Active {
			if a.Active {
				return -1
			}
			return 1
		}
		return a.Start.Compare(b.Start)
	})
	return out
}

const suppressedKey = "release/freeze-windows"

func suppressKey(clusterName, window string) string { return clusterName + "/" + window }

// suppressed maps cluster/window to the start (Unix seconds) of the
// occurrence someone ended early.
func (s *Service) suppressed(ctx context.Context) map[string]int64 {
	var doc map[string]int64
	if _, err := state.GetJSON(ctx, s.State, suppressedKey, &doc); err != nil && !errors.Is(err, state.ErrNotFound) {
		s.Log.Warn("reading freeze windows", "err", err)
	}
	return doc
}

// WindowUnfrozen records that a scheduled freeze of clusterName was lifted
// by hand: its window does not freeze the cluster again until its next
// occurrence.
func (s *Service) WindowUnfrozen(ctx context.Context, clusterName, window string) {
	now := s.now()
	for _, w := range s.Policy.FreezeWindows {
		if w.Name != window {
			continue
		}
		start, end, active, ok := w.Occurrence(now)
		if !ok || !active {
			return
		}
		err := state.UpdateJSON(ctx, s.State, suppressedKey, func(doc *map[string]int64, _ bool) (bool, error) {
			if *doc == nil {
				*doc = map[string]int64{}
			}
			(*doc)[suppressKey(clusterName, window)] = start.Unix()
			// Forget occurrences that ended.
			for k, v := range *doc {
				if time.Unix(v, 0).Before(now.Add(-60 * 24 * time.Hour)) {
					delete(*doc, k)
				}
			}
			return true, nil
		})
		if err != nil {
			s.Log.Warn("recording an early unfreeze", "cluster", clusterName, "window", window, "err", err)
		}
		s.Log.Info("freeze window lifted by hand", "cluster", clusterName, "window", window, "until", end)
		return
	}
}

// applyFreezeWindows freezes the clusters whose windows are active. A
// cluster frozen already (by hand or another window) is left alone; the
// freeze ends at the end of the occurrence.
func (s *Service) applyFreezeWindows(ctx context.Context) {
	if len(s.Policy.FreezeWindows) == 0 {
		return
	}
	sup := s.suppressed(ctx)
	for _, ws := range s.Windows(ctx) {
		if !ws.Active {
			continue
		}
		w := ws.Window
		for _, name := range ws.Clusters {
			if sup[suppressKey(name, w.Name)] == ws.Start.Unix() {
				continue
			}
			cl, ok := s.Clusters.Get(name)
			if !ok || cl.Store == nil || !cl.Store.Ready() || s.Clusters.FreezeOf(name).Active {
				continue
			}
			reason := cmp.Or(w.Reason, "Scheduled freeze window "+w.Name)
			by := "schedule:" + w.Name
			fs, err := s.Clusters.FreezeWith(ctx, name, cluster.FreezeOptions{
				Reason: reason, By: by, ExpiresAt: ws.End, Namespaces: w.Namespaces, Window: w.Name,
			})
			if errors.Is(err, cluster.ErrAlreadyFrozen) {
				continue
			}
			scope := "all namespaces"
			if len(w.Namespaces) > 0 {
				scope = "namespaces " + strings.Join(w.Namespaces, ", ")
			}
			detail := fmt.Sprintf("Window %s (%s): froze %s until %s; suspended %d objects", w.Name, w.Schedule(), scope, ws.End.UTC().Format(time.RFC3339), len(fs.Targets))
			if err != nil {
				s.audit(by, nil, name, "freeze", "cluster/"+name, detail, audit.StatusError, err)
				s.Log.Warn("scheduled freeze", "cluster", name, "window", w.Name, "err", err)
				continue
			}
			s.audit(by, nil, name, "freeze", "cluster/"+name, detail, audit.StatusOK, nil)
			s.emit(Event{
				Type: EventFreeze, Severity: "warning",
				Title:   fmt.Sprintf("%s frozen by window %s", name, w.Name),
				Text:    fmt.Sprintf("%s. Until %s; %s.", reason, ws.End.In(w.loc).Format("Mon 2 Jan 15:04 MST"), scope),
				Cluster: name, Tier: cl.Config.Tier, By: by,
			})
		}
	}
}

// When formats an instant of the window in its time zone, e.g.
// "Fri 11 Dec 16:00 EST".
func (w FreezeWindow) When(t time.Time) string {
	if w.loc == nil {
		return t.UTC().Format("Mon 2 Jan 15:04 MST")
	}
	return t.In(w.loc).Format("Mon 2 Jan 15:04 MST")
}
