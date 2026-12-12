// Package audit records operator actions performed through the UI for
// visibility and accountability across clusters.
//
// The log is kept in memory and, when attached to a state.Store, synced to
// it: entries then survive restarts and every replica shows the entries of
// the others. Sinks forward each entry recorded by this process to a SIEM.
package audit

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

// Status describes the outcome of an audited action.
type Status string

const (
	StatusOK     Status = "ok"
	StatusDenied Status = "denied"
	StatusError  Status = "error"
)

// ReleaseRef links a decision to its rollout without parsing free text.
type ReleaseRef struct {
	RequestID string `json:"requestID,omitempty"`
	ReleaseID string `json:"releaseID,omitempty"`
	Commit    string `json:"commit,omitempty"`
}

// Entry is a single recorded operator action.
type Entry struct {
	ReleaseRef
	UID     string    `json:"uid"`
	Time    time.Time `json:"time"`
	User    string    `json:"user"`
	Groups  []string  `json:"groups,omitempty"`
	Cluster string    `json:"cluster"`
	Action  string    `json:"action"`
	Target  string    `json:"target"`
	Detail  string    `json:"detail,omitempty"`
	Status  Status    `json:"status"`
	Error   string    `json:"error,omitempty"`
}

// StateKey is where an attached Log keeps its entries.
const StateKey = "audit/log"

// maxStoredBytes keeps the stored log well under the 1 MiB of a ConfigMap.
const maxStoredBytes = 900 << 10

// Log is a thread-safe bounded list of audit entries, oldest first.
type Log struct {
	mu       sync.RWMutex
	entries  []Entry
	max      int
	onRecord func()

	st    state.Store
	dirty bool   // entries recorded here that are not stored yet
	seq   uint64 // bumped by every Record, to detect records during a sync

	sinkOnce sync.Once
	sinkCh   chan Entry
	sinks    []func(Entry)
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

// Attach makes Sync persist the log in st under StateKey.
func (l *Log) Attach(st state.Store) { l.st = st }

// Durable reports whether entries outlive the process.
func (l *Log) Durable() bool { return l != nil && l.st != nil && l.st.Durable() }

// AddSink forwards every entry recorded by this process to fn, from a
// background goroutine. Entries are dropped when fn falls far behind.
func (l *Log) AddSink(fn func(Entry)) {
	l.mu.Lock()
	l.sinks = append(l.sinks, fn)
	l.mu.Unlock()
	l.sinkOnce.Do(func() {
		l.sinkCh = make(chan Entry, 512)
		go func() {
			for e := range l.sinkCh {
				l.mu.RLock()
				sinks := slices.Clone(l.sinks)
				l.mu.RUnlock()
				for _, s := range sinks {
					s(e)
				}
			}
		}()
	})
}

func newUID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Record appends an entry, assigning its UID and timestamp when unset.
func (l *Log) Record(e Entry) Entry {
	if l == nil {
		return e
	}
	if e.UID == "" {
		e.UID = newUID()
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	if len(e.Groups) > 0 {
		e.Groups = slices.Clone(e.Groups)
	}
	l.mu.Lock()
	l.entries = append(l.entries, e)
	if len(l.entries) > 1 && e.Time.Before(l.entries[len(l.entries)-2].Time) {
		sortEntries(l.entries)
	}
	if over := len(l.entries) - l.max; over > 0 {
		l.entries = slices.Delete(l.entries, 0, over)
	}
	l.dirty = true
	l.seq++
	cb := l.onRecord
	ch := l.sinkCh
	l.mu.Unlock()
	if ch != nil {
		select {
		case ch <- e:
		default: // a sink is stuck: drop rather than block the UI
		}
	}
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

// Sync merges the stored log with this process's entries: it loads entries
// written by other replicas (or before a restart) and stores the ones
// recorded here. Without an attached store it does nothing.
func (l *Log) Sync(ctx context.Context) error {
	if l == nil || l.st == nil {
		return nil
	}
	l.mu.RLock()
	local := slices.Clone(l.entries)
	dirty, seq := l.dirty, l.seq
	l.mu.RUnlock()

	var merged []Entry
	err := state.Update(ctx, l.st, StateKey, func(old []byte) ([]byte, bool, error) {
		var remote []Entry
		if len(old) > 0 {
			if err := json.Unmarshal(old, &remote); err != nil {
				return nil, false, fmt.Errorf("decoding stored audit log: %w", err)
			}
		}
		merged = mergeEntries(remote, local, l.max)
		if !dirty || !addsTo(remote, merged) {
			return nil, false, nil
		}
		data, kept := encodeCapped(merged)
		merged = kept
		return data, true, nil
	})
	if err != nil {
		return err
	}

	l.mu.Lock()
	before := len(l.entries)
	known := make(map[string]bool, before)
	for _, e := range l.entries {
		known[e.UID] = true
	}
	added := 0
	for _, e := range merged {
		if !known[e.UID] {
			added++
		}
	}
	// Keep what was recorded while syncing: it is stored next time.
	l.entries = mergeEntries(merged, l.entries, l.max)
	if l.seq == seq {
		l.dirty = false
	}
	cb := l.onRecord
	l.mu.Unlock()
	if added > 0 && cb != nil {
		cb()
	}
	return nil
}

// Run syncs the log every interval until ctx is done, and a last time then.
func (l *Log) Run(ctx context.Context, interval time.Duration, log *slog.Logger) {
	if l == nil || l.st == nil {
		return
	}
	failing := false
	doSync := func(ctx context.Context) {
		err := l.Sync(ctx)
		switch {
		case err != nil && !failing:
			log.Warn("syncing audit log", "err", err)
			failing = true
		case err == nil && failing:
			log.Info("audit log sync recovered")
			failing = false
		}
	}
	doSync(ctx)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			doSync(flushCtx)
			cancel()
			return
		case <-t.C:
			doSync(ctx)
		}
	}
}

func sortEntries(es []Entry) {
	slices.SortStableFunc(es, func(a, b Entry) int {
		return cmp.Or(a.Time.Compare(b.Time), cmp.Compare(a.UID, b.UID))
	})
}

// mergeEntries returns the union of a and b by UID, oldest first, keeping
// the newest max entries.
func mergeEntries(a, b []Entry, max int) []Entry {
	seen := make(map[string]bool, len(a)+len(b))
	out := make([]Entry, 0, len(a)+len(b))
	for _, list := range [][]Entry{a, b} {
		for _, e := range list {
			if e.UID == "" || seen[e.UID] {
				continue
			}
			seen[e.UID] = true
			out = append(out, e)
		}
	}
	sortEntries(out)
	if over := len(out) - max; over > 0 {
		out = out[over:]
	}
	return out
}

// addsTo reports whether merged holds an entry that stored does not.
func addsTo(stored, merged []Entry) bool {
	have := make(map[string]bool, len(stored))
	for _, e := range stored {
		have[e.UID] = true
	}
	for _, e := range merged {
		if !have[e.UID] {
			return true
		}
	}
	return false
}

// encodeCapped encodes entries, dropping the oldest until they fit.
func encodeCapped(entries []Entry) ([]byte, []Entry) {
	for {
		data, _ := json.Marshal(entries)
		if len(data) <= maxStoredBytes || len(entries) <= 1 {
			return data, entries
		}
		entries = entries[max(1, len(entries)/10):]
	}
}

// --- Sinks ---

// LogSink writes each entry as a structured log line, for log shippers.
func LogSink(log *slog.Logger) func(Entry) {
	return func(e Entry) {
		log.Info("audit", "uid", e.UID, "time", e.Time, "user", e.User, "groups", e.Groups,
			"cluster", e.Cluster, "action", e.Action, "target", e.Target, "detail", e.Detail,
			"status", string(e.Status), "error", e.Error)
	}
}

// WebhookSink POSTs each entry as JSON to url, with an optional bearer
// token, for a SIEM. Failed deliveries are retried twice, then logged.
func WebhookSink(url, token string, log *slog.Logger) func(Entry) {
	client := &http.Client{Timeout: 10 * time.Second}
	return func(e Entry) {
		body, _ := json.Marshal(struct {
			Source string `json:"source"`
			Entry
		}{"fluxcd-ui", e})
		var err error
		for attempt := range 3 {
			if attempt > 0 {
				time.Sleep(time.Duration(attempt) * time.Second)
			}
			if err = postJSON(client, url, token, body); err == nil {
				return
			}
		}
		log.Warn("delivering audit entry to webhook", "uid", e.UID, "err", err)
	}
}

func postJSON(c *http.Client, url, token string, body []byte) error {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		return fmt.Errorf("webhook answered %s", res.Status)
	}
	return nil
}
