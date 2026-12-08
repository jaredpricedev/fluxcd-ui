// Package audit records operator actions performed through the UI for
// visibility and accountability across clusters.
package audit

import (
	"slices"
	"sync"
	"time"
)

// Status describes the outcome of an audited action.
type Status string

const (
	StatusOK     Status = "ok"
	StatusDenied Status = "denied"
	StatusError  Status = "error"
)

// Entry is a single recorded operator action.
type Entry struct {
	ID      uint64
	Time    time.Time
	User    string
	Groups  []string
	Cluster string
	Action  string
	Target  string
	Detail  string
	Status  Status
	Error   string
}

// Log is a thread-safe bounded ring buffer of audit entries.
type Log struct {
	mu       sync.RWMutex
	entries  []Entry
	max      int
	nextID   uint64
	onRecord func()
}

// New returns an audit Log retaining at most maxEntries records (default 500).
func New(maxEntries int, onRecord func()) *Log {
	if maxEntries <= 0 {
		maxEntries = 500
	}
	return &Log{
		entries:  make([]Entry, 0, min(maxEntries, 64)),
		max:      maxEntries,
		onRecord: onRecord,
	}
}

// Record appends an entry, assigning its ID and timestamp when unset.
func (l *Log) Record(e Entry) Entry {
	if l == nil {
		return e
	}
	l.mu.Lock()
	l.nextID++
	e.ID = l.nextID
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	if len(e.Groups) > 0 {
		e.Groups = slices.Clone(e.Groups)
	}
	if len(l.entries) >= l.max {
		copy(l.entries, l.entries[1:])
		l.entries[len(l.entries)-1] = e
	} else {
		l.entries = append(l.entries, e)
	}
	cb := l.onRecord
	l.mu.Unlock()
	if cb != nil {
		cb()
	}
	return e
}

// List returns entries newest-first, optionally filtered by cluster and capped
// at limit (0 returns all matching entries).
func (l *Log) List(cluster string, limit int) []Entry {
	if l == nil {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()

	out := make([]Entry, 0, len(l.entries))
	for i := len(l.entries) - 1; i >= 0; i-- {
		e := l.entries[i]
		if cluster != "" && e.Cluster != cluster {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}
