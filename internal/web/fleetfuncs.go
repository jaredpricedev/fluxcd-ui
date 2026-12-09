package web

import (
	"html/template"
	"strconv"
	"strings"
	"time"
)

// fleetFuncs are the template helpers of the fleet, apps and release views.
func fleetFuncs() template.FuncMap {
	return template.FuncMap{
		// sevClass colors an attention card's icon by severity.
		"sevClass": func(sev string) string {
			switch sev {
			case "critical":
				return "bg-red-50 text-red-600 ring-red-200 dark:bg-red-500/10 dark:text-red-400 dark:ring-red-500/30"
			case "action":
				return "bg-indigo-50 text-indigo-600 ring-indigo-200 dark:bg-indigo-500/10 dark:text-indigo-300 dark:ring-indigo-500/30"
			case "warning":
				return "bg-amber-50 text-amber-600 ring-amber-200 dark:bg-amber-500/10 dark:text-amber-300 dark:ring-amber-500/30"
			}
			return "bg-sky-50 text-sky-600 ring-sky-200 dark:bg-sky-500/10 dark:text-sky-300 dark:ring-sky-500/30"
		},
		"sevLabel": func(sev string) string {
			switch sev {
			case "critical":
				return "Failing"
			case "action":
				return "Your move"
			case "warning":
				return "Blocked"
			}
			return "FYI"
		},
		// toneDot colors an activity item's dot.
		"toneDot": func(tone string) string {
			switch tone {
			case "ok":
				return "bg-emerald-500 ring-emerald-100 dark:ring-emerald-500/20"
			case "fail":
				return "bg-red-500 ring-red-100 dark:ring-red-500/20"
			case "warn":
				return "bg-amber-500 ring-amber-100 dark:ring-amber-500/20"
			case "pending":
				return "bg-sky-500 ring-sky-100 dark:ring-sky-500/20"
			}
			return "bg-slate-400 ring-slate-100 dark:ring-slate-700"
		},
		// laneTone colors a lane's status line.
		"laneTone": func(tone string) string {
			switch tone {
			case "fail":
				return "text-red-600 dark:text-red-400"
			case "active":
				return "text-sky-600 dark:text-sky-300"
			case "wait":
				return "text-amber-700 dark:text-amber-300"
			}
			return "text-emerald-700 dark:text-emerald-400"
		},
		// transClass colors a lane connector by what it waits for.
		"transClass": func(kind string) string {
			switch kind {
			case "synced":
				return "text-emerald-500 dark:text-emerald-400"
			case "promote", "approval-needed":
				return "text-indigo-500 dark:text-indigo-400"
			case "auto", "soak", "verifying":
				return "text-sky-500 dark:text-sky-400"
			case "awaiting", "held", "frozen":
				return "text-amber-500 dark:text-amber-400"
			case "blocked":
				return "text-red-500 dark:text-red-400"
			case "drift":
				return "text-violet-500 dark:text-violet-400"
			}
			return "text-slate-300 dark:text-slate-600"
		},
		"transFlowing": func(kind string) bool {
			switch kind {
			case "auto", "soak", "verifying":
				return true
			}
			return false
		},
		"transIcon": func(kind string) string {
			switch kind {
			case "synced":
				return "check"
			case "awaiting", "approval-needed":
				return "user"
			case "held", "idle-gate":
				return "lock"
			case "frozen":
				return "snow"
			case "blocked":
				return "ban"
			case "soak", "verifying":
				return "clock"
			case "auto":
				return "bolt"
			case "promote":
				return "arrow"
			}
			return "chevron"
		},
		"tierRing": func(tier string) string {
			switch strings.ToLower(tier) {
			case "prod", "production":
				return "from-rose-500 to-orange-400"
			case "staging", "stage", "stg":
				return "from-amber-400 to-yellow-300"
			}
			return "from-sky-500 to-indigo-500"
		},
		"greeting": func(t time.Time) string {
			switch h := t.Hour(); {
			case h < 5:
				return "Working late"
			case h < 12:
				return "Good morning"
			case h < 18:
				return "Good afternoon"
			}
			return "Good evening"
		},
		"pctDash": func(p int) string { return strconv.Itoa(p) + " " + strconv.Itoa(100-p) },
		"weekday": func(t time.Time) string { return t.Format("Mon") },
		"first":   func(s string) string { return strings.ToUpper(s[:min(1, len(s))]) },
		"rest":    func(n, limit int) int { return max(0, n-limit) },
		"chipData": func(name, value, label string, count int, selected string) filterChip {
			return filterChip{Name: name, Value: value, Label: label, Count: count, Selected: selected}
		},
		"limit": func(limit int, list any) any {
			switch l := list.(type) {
			case []string:
				return l[:min(limit, len(l))]
			case []attentionCard:
				return l[:min(limit, len(l))]
			case []activityItem:
				return l[:min(limit, len(l))]
			}
			return list
		},
	}
}

// filterChip is one radio pill of a filter bar.
type filterChip struct {
	Name, Value, Label, Selected string
	Count                        int
}
