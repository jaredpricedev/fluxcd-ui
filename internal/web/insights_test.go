package web

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// newInsightsTestServer serves the demo fleet with its deployment history.
func newInsightsTestServer(t *testing.T) *Server {
	t.Helper()
	broker := store.NewBroker(time.Millisecond)
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(broker, nil, log)
	if err != nil {
		t.Fatal(err)
	}
	rel := release.NewService(demo.Policy(), mgr, nil, state.NewMemory(), nil, log)
	if err := demo.SeedHistory(t.Context(), rel.History); err != nil {
		t.Fatal(err)
	}
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{Version: "test", Clusters: mgr, Audit: audit.New(10, nil), Release: rel}, log)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func getInsights(t *testing.T, srv http.Handler, target string) string {
	t.Helper()
	res, body := doAsOIDC(srv, http.MethodGet, target, "", authz.Identity{User: "jared"})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", target, res.StatusCode, body)
	}
	if csp := res.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "style-src 'self'") {
		t.Errorf("CSP = %q", csp)
	}
	// The CSP forbids inline styles and scripts.
	assertNotContains(t, body, "style=", "<style", "onclick", "onchange")
	if regexp.MustCompile(`<script(?:\s[^>]*)?>[^<]`).MatchString(body) {
		t.Error("inline script in the page")
	}
	return body
}

func TestInsightsPage(t *testing.T) {
	srv := newInsightsTestServer(t)

	body := getInsights(t, srv, "/insights")
	assertContains(t, body,
		"Delivery Insights",
		`href="/insights?cluster=dev" class="rounded-lg px-2.5 py-1 font-medium transition-colors bg-indigo-50`, // active nav
		`<option value="prod" selected>`, `<option value="30d" selected>`, "data-autosubmit",
		"Deployment frequency", "Lead time for changes", "Change failure rate", "Time to restore service",
		`aria-labelledby="deploy-chart-title deploy-chart-desc"`, "Deployments per week", "<path d=\"M",
		"Recent deployments into prod", "flux-system/</span>payments-api", "approval", "Show data table",
		`hx-get="/objects/ocirepositories/flux-system/checkout-ui?cluster=prod"`,
	)
	// Levels for the demo's prod tier over 30 days: weekly deployments, a
	// day of lead time, one failure in seven, restored within hours.
	for _, level := range []string{">High<", ">Medium<"} {
		assertContains(t, body, level)
	}

	body = getInsights(t, srv, "/insights?tier=staging&window=90d")
	assertContains(t, body, `<option value="staging" selected>`, `<option value="90d" selected>`,
		"Recent deployments into staging", "rolled-back", "rollback", "restored in", "in the last 90 days")

	body = getInsights(t, srv, "/insights?tier=dev&window=7d")
	assertContains(t, body, `<option value="dev" selected>`, "Deployments per day", "Being verified")

	// Unknown values fall back to the defaults.
	body = getInsights(t, srv, "/insights?tier=nope&window=1y")
	assertContains(t, body, `<option value="prod" selected>`, `<option value="30d" selected>`)
}

func TestInsightsEmpty(t *testing.T) {
	// The demo fleet without history: release management runs, nothing recorded.
	body := getInsights(t, newDemoTestServer(t), "/insights")
	assertContains(t, body, "No deployments recorded yet")
	assertNotContains(t, body, "Deployment frequency")

	// No release management at all.
	srv, _ := newTestServer(t, false)
	body = getInsights(t, srv, "/insights")
	assertContains(t, body, "Release management is not running")
}

func TestRoute(t *testing.T) {
	srv := newInsightsTestServer(t)
	for target, want := range map[string]string{
		"/insights": "GET /insights",
		"/objects/kustomizations/flux-system/infra": "GET /objects/{kind}/{namespace}/{name}",
		"/static/js/app.js":                         "GET /static/",
		"/no/such/page":                             "",
	} {
		if got := srv.Route(httptest.NewRequest(http.MethodGet, target, nil)); got != want {
			t.Errorf("Route(%s) = %q, want %q", target, got, want)
		}
	}
}

func TestDeploymentsChart(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	deps := []release.Deployment{
		{Tier: "prod", Time: now.Add(-time.Hour), Result: release.ResultSucceeded, Trigger: release.TriggerManual},
		{Tier: "prod", Time: now.Add(-2 * time.Hour), Result: release.ResultFailed, Trigger: release.TriggerManual},
		{Tier: "prod", Time: now.Add(-50 * time.Hour), Result: release.ResultSucceeded, Trigger: release.TriggerManual},
	}
	c := deploymentsChart(release.ComputeDORA(deps, "prod", 7*24*time.Hour, now))
	if len(c.Bars) != 7 || c.BucketLabel != "day" || c.Empty {
		t.Fatalf("bars = %d, label %q, empty %v", len(c.Bars), c.BucketLabel, c.Empty)
	}
	last := c.Bars[6]
	if len(last.Segs) != 2 || last.Segs[0].Class != segSucceeded || last.Segs[1].Class != segFailed {
		t.Fatalf("newest column segments = %+v", last.Segs)
	}
	// Only the data end (the top segment) is rounded.
	if strings.Contains(last.Segs[0].Path, "Q") || !strings.Contains(last.Segs[1].Path, "Q") {
		t.Errorf("rounding: %q / %q", last.Segs[0].Path, last.Segs[1].Path)
	}
	for _, b := range c.Bars {
		if b.W > 24 {
			t.Errorf("bar %.1f wide, want at most 24", b.W)
		}
	}
	if c.Max != 4 || len(c.Ticks) != 5 {
		t.Errorf("axis max %d with %d ticks", c.Max, len(c.Ticks))
	}

	empty := deploymentsChart(release.ComputeDORA(nil, "prod", 90*24*time.Hour, now))
	if !empty.Empty || len(empty.Bars) != 13 || empty.BucketLabel != "week" {
		t.Errorf("empty chart: empty %v, %d bars, %q", empty.Empty, len(empty.Bars), empty.BucketLabel)
	}
}

func TestNiceTicks(t *testing.T) {
	for _, tt := range []struct{ v, max, ticks int }{
		{0, 4, 5}, {3, 4, 5}, {4, 4, 5}, {7, 8, 5}, {13, 15, 4}, {41, 60, 4},
	} {
		m, ticks := niceTicks(tt.v, 0, 100)
		if m != tt.max || len(ticks) != tt.ticks {
			t.Errorf("niceTicks(%d) = %d with %d ticks, want %d with %d", tt.v, m, len(ticks), tt.max, tt.ticks)
		}
	}
}

func TestHumanDuration(t *testing.T) {
	for d, want := range map[time.Duration]string{
		30 * time.Second:             "30s",
		45 * time.Minute:             "45m",
		5*time.Hour + 20*time.Minute: "5h 20m",
		29*time.Hour + 5*time.Minute: "29h",
		3*24*time.Hour + 5*time.Hour: "3.2 days",
		12 * 24 * time.Hour:          "12 days",
	} {
		if got := humanDuration(d); got != want {
			t.Errorf("humanDuration(%s) = %q, want %q", d, got, want)
		}
	}
}
