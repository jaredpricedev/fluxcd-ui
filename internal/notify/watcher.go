package notify

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// WatcherOptions configures a Watcher.
type WatcherOptions struct {
	// Interval between polls (default 30s).
	Interval time.Duration
	// Threshold is the number of consecutive polls an object must be
	// failing before it is reported (default 2).
	Threshold int
	// AlertExisting also reports the objects already failing when a cluster
	// is first read. By default they are a baseline: they are reported
	// only once they recovered and failed again.
	AlertExisting bool
	// MaxEventsPerPoll caps the events of one poll (default 20): beyond
	// it, one summary event lists the others, so that an outage does not
	// flood the channel.
	MaxEventsPerPoll int
	Log              *slog.Logger
}

// watchedKinds are the kinds whose failures are reported.
var watchedKinds = []string{"kustomizations", "helmreleases"}

// observation is one Flux object as read by a poll.
type observation struct {
	Cluster, Tier   string
	KindID, Kind    string
	Namespace, Name string
	Status          flux.Status
	Revision        string
}

func (o observation) key() string {
	return o.Cluster + "\x00" + o.KindID + "\x00" + o.Namespace + "\x00" + o.Name
}

// clusterObservation is the objects of one cluster that could be read.
type clusterObservation struct {
	Cluster string
	Objects []observation
}

// fleet is what the Watcher reads: a *cluster.Manager in production.
type fleet interface {
	// observe returns the objects of the clusters that could be read
	// completely; clusters left out keep their state.
	observe(ctx context.Context) []clusterObservation
	// headline explains why an object fails ("" if unknown).
	headline(ctx context.Context, o observation) string
}

// track is the state of an object that is not Ready.
type track struct {
	failed   int  // consecutive polls in StateFailed
	alerted  bool // a diagnosis event was sent for this failure episode
	baseline bool // was failing when its cluster was first read
}

// Watcher polls the fleet and emits a diagnosis event when a Kustomization or
// HelmRelease keeps failing, and a recovered event when it is Ready again.
// It only remembers objects that are not Ready, so its memory is bounded by
// the fleet's failing objects.
type Watcher struct {
	n      *Notifier
	src    fleet
	opts   WatcherOptions
	log    *slog.Logger
	tracks map[string]*track
	seen   map[string]bool // clusters read at least once
}

// NewWatcher returns a Watcher of mgr's clusters sending to n.
func NewWatcher(mgr *cluster.Manager, n *Notifier, opts WatcherOptions) *Watcher {
	return newWatcher(managerFleet{mgr: mgr}, n, opts)
}

func newWatcher(src fleet, n *Notifier, opts WatcherOptions) *Watcher {
	if opts.Interval <= 0 {
		opts.Interval = 30 * time.Second
	}
	if opts.Threshold <= 0 {
		opts.Threshold = 2
	}
	if opts.MaxEventsPerPoll <= 0 {
		opts.MaxEventsPerPoll = 20
	}
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	return &Watcher{
		n: n, src: src, opts: opts, log: log.With("component", "notify-watcher"),
		tracks: map[string]*track{}, seen: map[string]bool{},
	}
}

// Run polls until ctx is done. It returns at once when the Notifier sends
// neither diagnosis nor recovered events.
func (w *Watcher) Run(ctx context.Context) {
	if w == nil || (!w.n.Wants(TypeDiagnosis) && !w.n.Wants(TypeRecovered)) {
		return
	}
	t := time.NewTicker(w.opts.Interval)
	defer t.Stop()
	for {
		for _, ev := range w.poll(ctx) {
			w.n.Notify(ev)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// poll reads the fleet once and returns the events to send.
func (w *Watcher) poll(ctx context.Context) []Event {
	var events []Event
	for _, co := range w.src.observe(ctx) {
		first := !w.seen[co.Cluster]
		w.seen[co.Cluster] = true
		present := make(map[string]bool, len(co.Objects))
		for _, o := range co.Objects {
			key := o.key()
			present[key] = true
			t := w.tracks[key]
			switch o.Status.State {
			case flux.StateSuspended:
				// Flux ignores it: keep what we know until it is resumed.
			case flux.StateFailed:
				if t == nil {
					t = &track{baseline: first && !w.opts.AlertExisting}
					w.tracks[key] = t
				}
				t.failed++
				if !t.alerted && !t.baseline && t.failed >= w.opts.Threshold {
					t.alerted = true
					events = append(events, w.diagnosisEvent(ctx, o))
				}
			case flux.StateReady:
				if t != nil {
					if t.alerted {
						events = append(events, recoveredEvent(o))
					}
					delete(w.tracks, key)
				}
			default: // progressing or unknown: not failing right now
				if t != nil {
					t.failed = 0
					if !t.alerted && !t.baseline {
						delete(w.tracks, key)
					}
				}
			}
		}
		// Forget the objects of this cluster that are gone.
		prefix := co.Cluster + "\x00"
		for key := range w.tracks {
			if strings.HasPrefix(key, prefix) && !present[key] {
				delete(w.tracks, key)
			}
		}
	}
	return w.capEvents(events)
}

// capEvents keeps the first MaxEventsPerPoll events and summarizes the rest.
func (w *Watcher) capEvents(events []Event) []Event {
	limit := w.opts.MaxEventsPerPoll
	if len(events) <= limit {
		return events
	}
	kept, rest := events[:limit-1], events[limit-1:]
	var lines []string
	failing := 0
	for _, ev := range rest {
		if ev.Type == TypeDiagnosis {
			failing++
		}
		if len(lines) < 30 {
			lines = append(lines, "• "+ev.Title)
		}
	}
	if len(rest) > len(lines) {
		lines = append(lines, fmt.Sprintf("… and %d more", len(rest)-len(lines)))
	}
	sum := Event{
		Type:     TypeDiagnosis,
		Severity: SeverityWarning,
		Title:    fmt.Sprintf("%d more Flux objects changed state (%d failing)", len(rest), failing),
		Text:     strings.Join(lines, "\n"),
		Link:     "/",
	}
	if failing > 0 {
		sum.Severity = SeverityError
	}
	return append(kept, sum)
}

func (w *Watcher) diagnosisEvent(ctx context.Context, o observation) Event {
	ev := Event{
		Type:     TypeDiagnosis,
		Severity: SeverityError,
		Title:    fmt.Sprintf("%s %s/%s is failing on %s", o.Kind, o.Namespace, o.Name, o.Cluster),
		Cluster:  o.Cluster, Tier: o.Tier,
		Kind: o.Kind, Namespace: o.Namespace, Name: o.Name,
		Version: o.Revision,
		Link:    ObjectLink(o.Cluster, o.KindID, o.Namespace, o.Name),
	}
	var text []string
	if h := w.src.headline(ctx, o); h != "" {
		text = append(text, h)
	}
	if o.Status.Message != "" {
		text = append(text, truncate(o.Status.Message, 1000))
	}
	ev.Text = strings.Join(text, "\n")
	if o.Status.Reason != "" {
		ev.Fields = map[string]string{"Reason": o.Status.Reason}
	}
	return ev
}

func recoveredEvent(o observation) Event {
	return Event{
		Type:     TypeRecovered,
		Severity: SeverityInfo,
		Title:    fmt.Sprintf("%s %s/%s recovered on %s", o.Kind, o.Namespace, o.Name, o.Cluster),
		Text:     truncate(o.Status.Message, 1000),
		Cluster:  o.Cluster, Tier: o.Tier,
		Kind: o.Kind, Namespace: o.Namespace, Name: o.Name,
		Version: o.Revision,
		Link:    ObjectLink(o.Cluster, o.KindID, o.Namespace, o.Name),
	}
}

// managerFleet reads the clusters of a cluster.Manager.
type managerFleet struct {
	mgr *cluster.Manager
}

func (f managerFleet) observe(ctx context.Context) []clusterObservation {
	var out []clusterObservation
	for _, info := range f.mgr.Clusters() {
		cl, ok := f.mgr.Get(info.Name)
		if !ok || !cl.Connected || cl.Store == nil {
			continue
		}
		co := clusterObservation{Cluster: info.Name}
		complete := true
		for _, id := range watchedKinds {
			k, _ := flux.KindByID(id)
			st := cl.Store.State(id)
			if !st.Installed {
				continue
			}
			if !st.Synced {
				complete = false
				break
			}
			rows, err := cl.Store.List(ctx, k)
			if err != nil {
				complete = false
				break
			}
			for _, r := range rows {
				co.Objects = append(co.Objects, observation{
					Cluster: info.Name, Tier: info.Tier,
					KindID: k.ID, Kind: k.GVK.Kind,
					Namespace: r.Namespace, Name: r.Name,
					Status: r.Status, Revision: r.Revision,
				})
			}
		}
		if complete {
			out = append(out, co)
		}
	}
	return out
}

func (f managerFleet) headline(ctx context.Context, o observation) string {
	cl, ok := f.mgr.Get(o.Cluster)
	if !ok || cl.Store == nil {
		return ""
	}
	k, ok := flux.KindByID(o.KindID)
	if !ok {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if d := cl.Store.Diagnose(ctx, k, o.Namespace, o.Name); d != nil && d.Severity != "ok" {
		return d.Headline
	}
	return ""
}
