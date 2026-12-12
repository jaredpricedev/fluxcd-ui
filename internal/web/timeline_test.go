package web

import (
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

var tlT0 = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

// testTimeline is a 1h window whose now is tlT0 + 47m.
func testTimeline() *timeline {
	now := tlT0.Add(47 * time.Minute)
	tl := &timeline{Window: tlWindowFor("1h"), Now: now}
	tl.End = now.Add(time.Duration(float64(time.Hour) * tlFuture))
	tl.Start = tl.End.Add(-time.Hour)
	return tl
}

func spanAt(t time.Duration) time.Time { return tlT0.Add(t) }

// A release into a stage reads as what happened to it: verifying (with how
// far along, ending when it will have been healthy long enough), verified,
// failed and rolled back, a rollback, or a release whose build never came.
func TestTimelineDeploySpans(t *testing.T) {
	tl := testTimeline()
	dep := release.Deployment{ID: "d1", Time: tl.Now.Add(-4 * time.Minute), Cluster: "dev1", Version: "2.0.0-dev1@sha256:aaa", Digest: "sha256:0123456789ab", Trigger: "auto"}
	for _, c := range []struct {
		name  string
		ro    release.Rollout
		label string
		tone  string
		to    time.Time
	}{
		{"verifying", release.Rollout{Phase: release.PhaseVerifying, ArrivedAt: tl.Now.Add(-3 * time.Minute), HealthySince: tl.Now.Add(-2 * time.Minute), HealthyFor: 4 * time.Minute},
			"Verifying 2.0.0-dev1 · 0123456", "active", tl.Now.Add(2 * time.Minute)},
		{"succeeded", release.Rollout{Phase: release.PhaseSucceeded, Finished: tl.Now.Add(-time.Minute)},
			"Verified 2.0.0-dev1 · 0123456", "ok", tl.Now.Add(-time.Minute)},
		{"rolled back", release.Rollout{Phase: release.PhaseRolledBack, Finished: tl.Now.Add(-time.Minute)},
			"Failed 2.0.0-dev1 · 0123456, rolled back", "fail", tl.Now.Add(-time.Minute)},
		{"rollback", release.Rollout{Phase: release.PhaseSucceeded, RollbackOf: "d0", Finished: tl.Now.Add(-time.Minute)},
			"Rolled back to 2.0.0-dev1 · 0123456", "wait", tl.Now.Add(-time.Minute)},
		{"fetch timed out", release.Rollout{Phase: release.PhaseSuperseded, Message: "released, but the fetch timed out: held again on the build it ran", Finished: tl.Now.Add(-time.Minute)},
			"No new build fetched", "muted", tl.Now.Add(-time.Minute)},
	} {
		t.Run(c.name, func(t *testing.T) {
			sp, ok := tlDeploySpan(tl, dep, map[string]release.Rollout{"d1": c.ro})
			if !ok || sp.Label != c.label || sp.Tone != c.tone || !sp.from.Equal(dep.Time) || !sp.to.Equal(c.to) {
				t.Fatalf("span %q %s %s–%s, want %q %s ending %s", sp.Label, sp.Tone, sp.from, sp.to, c.label, c.tone, c.to)
			}
			if c.ro.Phase == release.PhaseVerifying && int(sp.Progress+0.5) != 67 {
				t.Fatalf("progress %v, want 67 (4m of the 6m from release to healthy long enough)", sp.Progress)
			}
		})
	}
}

// What happened in a stage is drawn over the builds it ran: a build's span
// is cut around it, and what overlaps that goes on a track of its own.
func TestTimelineLayoutPaintsOverBuilds(t *testing.T) {
	tl := testTimeline()
	base := []tlSpan{{Label: "Runs A", Sub: "since 12:00", from: spanAt(0), to: tl.End}}
	over := []tlSpan{
		{Label: "Soak", from: spanAt(25 * time.Minute), to: spanAt(40 * time.Minute)},
		{Label: "Verified", from: spanAt(20 * time.Minute), to: spanAt(30 * time.Minute)},
	}
	tracks := tl.layout(base, over)
	if len(tracks) != 2 {
		t.Fatalf("%d tracks, want 2", len(tracks))
	}
	var got []string
	for _, s := range tracks[0] {
		got = append(got, s.Label+" "+s.from.Format("15:04")+"–"+s.to.Format("15:04"))
	}
	want := []string{"Runs A 12:00–12:20", "Verified 12:20–12:30", "Runs A 12:30–13:00"}
	if strings.Join(got, ", ") != strings.Join(want, ", ") {
		t.Fatalf("track 0 = %v, want %v", got, want)
	}
	if tracks[0][2].Sub != "" {
		t.Fatalf("the cut build repeats its sub %q", tracks[0][2].Sub)
	}
	if len(tracks[1]) != 1 || tracks[1][0].Label != "Soak" {
		t.Fatalf("track 1 = %+v, want the soak", tracks[1])
	}
	for _, tr := range tracks {
		for _, s := range tr {
			if s.Left < 0 || s.Width <= 0 || s.Left+s.Width > 100.001 {
				t.Fatalf("%s placed at %v+%v", s.Label, s.Left, s.Width)
			}
		}
	}
}

// A cluster's freeze, and the freeze windows that apply to it, shade its
// rows; a window its cluster is exempt from does not.
func TestTimelineFreezeBands(t *testing.T) {
	tl := testTimeline()
	d := &tlData{
		freezes: map[string]cluster.FreezeState{"dev1": {Active: true, Since: spanAt(30 * time.Minute), ExpiresAt: spanAt(55 * time.Minute), By: "ops", Reason: "change freeze"}},
		windows: []release.WindowStatus{
			{Window: release.FreezeWindow{Name: "nightly"}, Clusters: []string{"dev1", "dev2"}, Start: spanAt(58 * time.Minute), End: spanAt(90 * time.Minute)},
			{Window: release.FreezeWindow{Name: "exempt"}, Clusters: []string{"dev1"}, Suppressed: []string{"dev1"}, Start: spanAt(50 * time.Minute), End: spanAt(52 * time.Minute)},
		},
	}
	bands := tlFreezeBands(tl, "dev1", d)
	if len(bands) != 2 || bands[0].Label != "❄ Frozen" || !bands[0].to.Equal(spanAt(55*time.Minute)) || bands[1].Label != "❄ nightly" {
		t.Fatalf("dev1 bands = %+v", bands)
	}
	if got := tlFreezeBands(tl, "dev2", d); len(got) != 1 || got[0].Label != "❄ nightly" {
		t.Fatalf("dev2 bands = %+v", got)
	}
}

var tlAppRE = regexp.MustCompile(`data-tl-app="([^"]+)"`)

// lanesOn lists the apps on the timeline, by lane ID.
func lanesOn(body string) []string {
	var out []string
	for _, m := range tlAppRE.FindAllStringSubmatch(body, -1) {
		out = append(out, m[1])
	}
	return out
}

// appBlock is an app's part of the timeline.
func appBlock(t *testing.T, body, id string) string {
	t.Helper()
	i := strings.Index(body, `data-tl-app="`+id+`"`)
	if i < 0 {
		t.Fatalf("%s is not on the timeline", id)
	}
	block := body[i+1:]
	if j := strings.Index(block, `data-tl-app="`); j >= 0 {
		block = block[:j]
	}
	return block
}

func laneOf(t *testing.T, body, app string) string {
	t.Helper()
	for _, id := range lanesOn(body) {
		if strings.Contains(id, "-"+app+"-") {
			return id
		}
	}
	t.Fatalf("no lane for %s on the timeline", app)
	return ""
}

// The Releases page draws each pipeline app against time and says, beside
// it, what its next build waits for: here a build kmbldr just pushed, which
// dev2 pulled and is soaking. Releasing it shows it verifying in dev1.
// Nothing on the page is positioned with a style attribute, which the
// Content-Security-Policy would block.
func TestReleaseTimeline(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	srv.opts.Release.Reconcile(ctx)
	if _, err := g.PushBuild(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	srv.opts.Release.InvalidateHeadCache()

	_, body := doAsOIDC(srv, http.MethodGet, "/promotions?window=3h", "", fleetAdmin)
	assertContains(t, body, "Release timeline", `id="release-inspector"`, "Outside pipelines (4)", `id="events"`)
	if n := len(lanesOn(body)); n != 11 {
		t.Fatalf("%d apps on the timeline, want 7 in pipelines and 4 outside", n)
	}
	if strings.Contains(body, ` style="`) {
		t.Fatal("the page sets a style attribute, which the CSP blocks")
	}
	payments := laneOf(t, body, "payments")
	// Picking an app or filtering the log keeps the window in a readable URL.
	assertContains(t, body, `hx-push-url="/promotions?lane=`+payments+`&amp;window=3h"`, `href="/promotions?log=payments&amp;window=3h#events"`)
	if strings.Contains(body, "hx-swap-oob") {
		t.Fatal("the page's own inspector is marked out of band")
	}
	// The timeline's refresh brings the inspector of the app picked.
	_, body = doAsOIDC(srv, http.MethodGet, "/fragments/promotions?window=3h&lane="+payments, "", fleetAdmin)
	assertContains(t, body, `data-lane="`+payments+`" aria-label="Release inspector" hx-swap-oob="true"`)

	_, body = doAsOIDC(srv, http.MethodGet, "/fragments/releases/inspect?window=3h&lane="+payments, "", fleetAdmin)
	assertContains(t, body, `data-lane="`+payments+`"`, "dev2 proves this build", "Healthy in dev2 for 1m15s",
		"Release to dev1: fetch the build and hold again", "Earliest release into dev1", "Healthy in dev1 for")
	_, body = doAsOIDC(srv, http.MethodGet, "/promotions?window=3h&lane="+payments, "", fleetAdmin)
	assertContains(t, appBlock(t, body, payments), "Soak ", "data-projected", "Release ≈ ", "Held on 2.0.0-dev1 · ")

	// Released past the gate: dev1 verifies it.
	form := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-2.0.0-dev1"}, "to": {demo.GatePrimary},
		"mode": {"freeze-gate"}, "override_gates": {"1"}, "reason": {"fix cannot wait"}}.Encode()
	if res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, fleetAdmin); res.StatusCode != http.StatusOK {
		t.Fatalf("break-glass release: %d %s", res.StatusCode, body)
	}
	_, body = doAsOIDC(srv, http.MethodGet, "/promotions?window=3h&lane="+payments, "", fleetAdmin)
	assertContains(t, body, "Verifying 2.0.0-dev1 · ", `data-event="promote"`)
	if block := appBlock(t, body, payments); strings.Contains(block, "Release ≈") || strings.Contains(block, "No release time yet") {
		t.Fatal("a release being verified is still drawn as waiting")
	}
	_, body = doAsOIDC(srv, http.MethodGet, "/fragments/releases/inspect?window=3h&lane="+payments, "", fleetAdmin)
	assertContains(t, body, "Started release of 2.0.0-dev1 · ", "to dev1")
}

// A build first seen just after fluxcd-ui began watching may be older than
// that: what it saw before a restart was kept in memory only. The
// inspector says so, and how to get the build out.
func TestReleaseInspectorFirstSeenCaveat(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	if _, err := g.PushUndatedBuild(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	// fluxcd-ui starts ten minutes after dev2 pulled the build.
	later := time.Now().Add(10 * time.Minute)
	srv.opts.Release.SetClock(func() time.Time { return later })
	srv.opts.Release.InvalidateHeadCache()
	srv.opts.Release.Reconcile(ctx)

	_, body := doAsOIDC(srv, http.MethodGet, "/promotions?window=3h", "", fleetAdmin)
	payments := laneOf(t, body, "payments")
	_, body = doAsOIDC(srv, http.MethodGet, "/fragments/releases/inspect?window=3h&lane="+payments, "", fleetAdmin)
	assertContains(t, body, "fluxcd-ui began watching at", "may already run it", "No release time yet: dev2 has to prove the build first.")
}

func TestFetchIsNotApplyOrVerification(t *testing.T) {
	ro := release.Rollout{ID: "one", KindID: "ocirepositories", Namespace: "flux-system", Name: "web", Cluster: "dev1", Phase: release.PhaseVerifying, Started: tlT0.Add(-time.Minute), ArrivedAt: tlT0.Add(-30 * time.Second), HealthyFor: 10 * time.Second, Consumers: 1, InventoryError: "chart source missing"}
	view := func() *whyView {
		d := &tlData{rollouts: map[string]release.Rollout{ro.ID: ro}}
		w := &whyView{To: ro.Cluster}
		(&Server{}).whyVerifying(w, d, ro.Object(), tlT0)
		return w
	}
	w := view()
	if len(w.Steps) != 5 || w.Steps[1].Title != "Source fetched in dev1" || w.Steps[2].State == "done" || !strings.Contains(w.Steps[3].Detail, "chart source missing") || w.Steps[4].State != "todo" {
		t.Fatalf("premature application or verification: %+v", w.Steps)
	}
	ro.Applied = 1
	ro.HealthySince = tlT0.Add(-time.Second)
	w = view()
	if w.Steps[2].State != "done" || w.Steps[3].State != "done" || !strings.Contains(w.Steps[4].Detail, atUTC(tlT0.Add(9*time.Second), tlT0)) {
		t.Fatal(w.Steps)
	}
	ro.HealthySince = time.Time{}
	ro.FailingSince = tlT0
	w = view()
	if w.Steps[3].State != "blocked" || w.Steps[4].Detail != "" {
		t.Fatal(w.Steps)
	}
}
