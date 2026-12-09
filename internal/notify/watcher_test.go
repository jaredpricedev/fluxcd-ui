package notify

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// fakeFleet is a fleet whose objects the test sets between polls.
type fakeFleet struct {
	clusters map[string]map[string]flux.State // cluster -> name -> state
	down     map[string]bool                  // clusters that cannot be read
}

func (f *fakeFleet) set(cluster, name string, s flux.State) {
	if f.clusters == nil {
		f.clusters = map[string]map[string]flux.State{}
	}
	if f.clusters[cluster] == nil {
		f.clusters[cluster] = map[string]flux.State{}
	}
	f.clusters[cluster][name] = s
}

func (f *fakeFleet) observe(context.Context) []clusterObservation {
	var out []clusterObservation
	names := make([]string, 0, len(f.clusters))
	for c := range f.clusters {
		names = append(names, c)
	}
	slices.Sort(names)
	for _, c := range names {
		if f.down[c] {
			continue
		}
		co := clusterObservation{Cluster: c}
		for name, st := range f.clusters[c] {
			co.Objects = append(co.Objects, observation{
				Cluster: c, Tier: c, KindID: "helmreleases", Kind: "HelmRelease",
				Namespace: "apps", Name: name,
				Status: flux.Status{State: st, Reason: "UpgradeFailed", Message: "boom"},
			})
		}
		slices.SortFunc(co.Objects, func(a, b observation) int { return strings.Compare(a.Name, b.Name) })
		out = append(out, co)
	}
	return out
}

func (f *fakeFleet) headline(_ context.Context, o observation) string {
	return "Helm upgrade of " + o.Name + " failed."
}

// summary renders events as "type:name" for comparison.
func summary(evs []Event) []string {
	out := []string{}
	for _, ev := range evs {
		out = append(out, ev.Type+":"+ev.Name)
	}
	return out
}

func TestWatcherStateMachine(t *testing.T) {
	f := &fakeFleet{down: map[string]bool{}}
	w := newWatcher(f, nil, WatcherOptions{Log: slog.New(slog.DiscardHandler)})
	ctx := t.Context()
	poll := func(want ...string) {
		t.Helper()
		if want == nil {
			want = []string{}
		}
		if got := summary(w.poll(ctx)); !slices.Equal(got, want) {
			t.Errorf("poll = %v, want %v", got, want)
		}
	}

	// First poll: "old" is already failing and only recorded as baseline.
	f.set("prod", "old", flux.StateFailed)
	f.set("prod", "api", flux.StateReady)
	f.set("prod", "paused", flux.StateSuspended)
	poll()
	poll() // still failing: no alert for the baseline
	if len(w.tracks) != 1 {
		t.Errorf("tracking %d objects, want only the failing one", len(w.tracks))
	}

	// "api" fails: reported on the second consecutive failing poll only.
	f.set("prod", "api", flux.StateFailed)
	poll()
	poll("diagnosis:api")
	poll() // once per episode

	// A retry in progress does not end the episode.
	f.set("prod", "api", flux.StateProgressing)
	poll()
	f.set("prod", "api", flux.StateFailed)
	poll()
	poll()

	// Recovery is reported, and forgotten.
	f.set("prod", "api", flux.StateReady)
	poll("recovered:api")
	poll()

	// A blip of one failing poll is not reported.
	f.set("prod", "api", flux.StateFailed)
	poll()
	f.set("prod", "api", flux.StateReady)
	poll()

	// The baseline object recovers silently, then a new failure is reported.
	f.set("prod", "old", flux.StateReady)
	poll()
	f.set("prod", "old", flux.StateFailed)
	poll()
	poll("diagnosis:old")

	// Suspended objects are skipped.
	f.clusters["prod"]["paused"] = flux.StateSuspended
	poll()
	poll()

	// A cluster that cannot be read keeps its state; one read for the first
	// time is a baseline too.
	f.set("dev", "web", flux.StateFailed)
	f.down["dev"] = true
	poll()
	f.down["dev"] = false
	poll()
	poll()

	// Deleted objects are forgotten: memory stays bounded.
	delete(f.clusters["prod"], "old")
	delete(f.clusters["dev"], "web")
	poll()
	if len(w.tracks) != 0 {
		t.Errorf("still tracking %d objects", len(w.tracks))
	}

	// Event content.
	f.set("prod", "api", flux.StateFailed)
	w.poll(ctx)
	evs := w.poll(ctx)
	if len(evs) != 1 {
		t.Fatalf("got %d events", len(evs))
	}
	ev := evs[0]
	if ev.Severity != SeverityError || ev.Cluster != "prod" || ev.Kind != "HelmRelease" ||
		!strings.Contains(ev.Title, "HelmRelease apps/api is failing on prod") ||
		!strings.Contains(ev.Text, "Helm upgrade of api failed.") || !strings.Contains(ev.Text, "boom") ||
		ev.Fields["Reason"] != "UpgradeFailed" || ev.Link != "/?cluster=prod&inspect=helmreleases/apps/api" {
		t.Errorf("diagnosis event = %+v", ev)
	}
}

func TestWatcherAlertExistingAndCap(t *testing.T) {
	f := &fakeFleet{}
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		f.set("prod", n, flux.StateFailed)
	}
	w := newWatcher(f, nil, WatcherOptions{AlertExisting: true, MaxEventsPerPoll: 3, Threshold: 1})
	evs := w.poll(t.Context())
	if got := summary(evs); !slices.Equal(got, []string{"diagnosis:a", "diagnosis:b", "diagnosis:"}) {
		t.Fatalf("poll = %v", got)
	}
	sum := evs[2]
	if !strings.HasPrefix(sum.Title, "3 more Flux objects") || !strings.Contains(sum.Text, "apps/e") {
		t.Errorf("summary = %+v", sum)
	}
}

func TestWatcherDemoFleet(t *testing.T) {
	mgr, err := demo.BuildManager(store.NewBroker(time.Millisecond), nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	// Default: what fails at startup is a baseline.
	w := NewWatcher(mgr, nil, WatcherOptions{})
	if evs := append(w.poll(ctx), w.poll(ctx)...); len(evs) != 0 {
		t.Errorf("baseline poll sent %v", summary(evs))
	}

	w = NewWatcher(mgr, nil, WatcherOptions{AlertExisting: true})
	if evs := w.poll(ctx); len(evs) != 0 {
		t.Errorf("first poll sent %v", summary(evs))
	}
	evs := w.poll(ctx)
	got := summary(evs)
	slices.Sort(got)
	if !slices.Equal(got, []string{"diagnosis:billing-app", "diagnosis:billing-infra"}) {
		t.Fatalf("second poll = %v", got)
	}
	for _, ev := range evs {
		if ev.Cluster != "staging" || ev.Tier != "staging" || ev.Kind != "Kustomization" || ev.Namespace != "flux-system" {
			t.Errorf("event = %+v", ev)
		}
		if ev.Text == "" {
			t.Errorf("no diagnosis text for %s", ev.Name)
		}
	}
}

func TestWatcherRunSends(t *testing.T) {
	rec := newRecorder(t)
	sink, _ := NewWebhookSink(rec.URL, "")
	n, err := New(Options{Sinks: []Sink{sink}, Events: []string{TypeDiagnosis}, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeFleet{}
	f.set("prod", "api", flux.StateFailed)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		newWatcher(f, n, WatcherOptions{Interval: time.Millisecond, AlertExisting: true}).Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for len(rec.requests()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	n.Close(t.Context())
	if reqs := rec.requests(); len(reqs) != 1 || decode(t, reqs[0])["name"] != "api" {
		t.Errorf("got %d deliveries, want 1 diagnosis", len(reqs))
	}
}
