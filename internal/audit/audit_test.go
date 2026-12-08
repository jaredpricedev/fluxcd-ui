package audit

import (
	"testing"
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
