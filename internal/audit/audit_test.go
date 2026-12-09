package audit

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

func TestRingBufferAndFilter(t *testing.T) {
	calls := 0
	l := New(3, func() { calls++ })
	l.Record(Entry{User: "alice", Cluster: "dev", Action: "reconcile", Status: StatusOK})
	l.Record(Entry{User: "bob", Cluster: "prod", Action: "promote", Status: StatusDenied})
	l.Record(Entry{User: "alice", Cluster: "dev", Action: "suspend", Status: StatusOK})
	l.Record(Entry{User: "carol", Cluster: "staging", Action: "freeze", Status: StatusOK})

	if calls != 4 {
		t.Fatalf("callbacks = %d, want 4", calls)
	}
	all := l.List("", 0)
	if len(all) != 3 {
		t.Fatalf("len = %d, want 3", len(all))
	}
	// Newest first, oldest ("reconcile" id 1) evicted.
	if all[0].Action != "freeze" || all[1].Action != "suspend" || all[2].Action != "promote" {
		t.Fatalf("unexpected order: %+v", all)
	}
	prod := l.List("prod", 0)
	if len(prod) != 1 || prod[0].User != "bob" {
		t.Fatalf("prod filter = %+v", prod)
	}
}

func TestSyncSharesAndPersistsEntries(t *testing.T) {
	ctx := context.Background()
	st := state.NewMemory()
	a, b := New(10, nil), New(10, nil)
	a.Attach(st)
	b.Attach(st)

	a.Record(Entry{User: "alice", Cluster: "dev", Action: "promote", Status: StatusOK})
	b.Record(Entry{User: "bob", Cluster: "prod", Action: "freeze", Status: StatusOK})
	for _, l := range []*Log{a, b, a} {
		if err := l.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(a.List("", 0)); got != 2 {
		t.Fatalf("replica a sees %d entries, want 2", got)
	}
	if got := len(b.List("", 0)); got != 2 {
		t.Fatalf("replica b sees %d entries, want 2", got)
	}

	// A restarted process loads the stored entries.
	restarted := New(10, nil)
	restarted.Attach(st)
	if err := restarted.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	got := restarted.List("", 0)
	if len(got) != 2 || got[0].User != "bob" && got[0].User != "alice" {
		t.Fatalf("after restart: %+v", got)
	}
	// Syncing again stores nothing new and keeps the entries unique.
	if err := restarted.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(restarted.List("", 0)); n != 2 {
		t.Fatalf("duplicates after resync: %d", n)
	}
}

func TestWebhookSink(t *testing.T) {
	got := make(chan map[string]any, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer s3cret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		got <- m
	}))
	defer srv.Close()

	l := New(10, nil)
	l.AddSink(WebhookSink(srv.URL, "s3cret", slog.New(slog.DiscardHandler)))
	l.Record(Entry{User: "alice", Action: "promote", Status: StatusOK})
	select {
	case m := <-got:
		if m["user"] != "alice" || m["source"] != "fluxcd-ui" || m["uid"] == "" {
			t.Fatalf("webhook payload = %v", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("webhook not called")
	}
}
