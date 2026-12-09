package metrics

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// scrape returns the exposition of h as a map of "name{labels}" to value.
func scrape(t *testing.T, h http.Handler) map[string]float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d: %s", rec.Code, rec.Body)
	}
	out := map[string]float64{}
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			t.Fatalf("bad sample line %q", line)
		}
		out[line[:i]] = v
	}
	return out
}

func newDemo(t *testing.T) *Metrics {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(store.NewBroker(time.Millisecond), nil, log)
	if err != nil {
		t.Fatal(err)
	}
	rel := release.NewService(demo.Policy(), mgr, nil, state.NewMemory(), nil, log)
	ctx := context.Background()
	if err := demo.SeedHistory(ctx, rel.History); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rel.Requests.Create(ctx, release.Request{
		RequestedBy: "alex", KindID: "ocirepositories", Kind: "OCIRepository", Namespace: "flux-system", Name: "payments-api",
		From: "staging", To: "prod", ToTier: "prod", Version: "1.4.2", MinApprovals: 1, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Freeze(ctx, "prod", "release freeze", "jared", time.Hour); err != nil {
		t.Fatal(err)
	}
	return New("test", mgr, rel, log)
}

func TestFleetMetrics(t *testing.T) {
	m := newDemo(t)
	got := scrape(t, m.Handler())

	want := map[string]float64{
		`fluxcdui_build_info{version="test"}`:                                                      1,
		`fluxcdui_cluster_connected{cluster="dev",tier="dev"}`:                                     1,
		`fluxcdui_cluster_frozen{cluster="prod",tier="prod"}`:                                      1,
		`fluxcdui_cluster_frozen{cluster="dev",tier="dev"}`:                                        0,
		`fluxcdui_promotion_requests{status="pending"}`:                                            1,
		`fluxcdui_promotion_requests{status="executed"}`:                                           0,
		`fluxcdui_scrape_errors{source="history"}`:                                                 0,
		`fluxcdui_resources{cluster="staging",kind="Kustomization",state="Failed",tier="staging"}`: 2,
		`fluxcdui_resources{cluster="prod",kind="HelmRelease",state="Failed",tier="prod"}`:         0,
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present %v), want %v", k, g, ok, v)
		}
	}

	// Every deployment of the history is counted once.
	total := 0.0
	for k, v := range got {
		if strings.HasPrefix(k, "fluxcdui_deployments_total{") {
			total += v
		}
	}
	if n := len(demo.History(time.Now())); total != float64(n) {
		t.Errorf("fluxcdui_deployments_total sums to %v, want %d", total, n)
	}
	if got[`fluxcdui_deployments_total{cluster="prod",result="rolled-back",tier="prod",trigger="approval"}`] < 1 {
		t.Error("no rolled-back prod deployment counted")
	}

	for _, tier := range []string{"dev", "staging", "prod"} {
		for _, name := range []string{"fluxcdui_dora_deployment_frequency_per_day", "fluxcdui_dora_lead_time_seconds", "fluxcdui_dora_change_failure_ratio"} {
			if v, ok := got[name+`{tier="`+tier+`"}`]; !ok || v < 0 {
				t.Errorf("%s{tier=%q} = %v (present %v)", name, tier, v, ok)
			}
		}
	}
	if v := got[`fluxcdui_dora_time_to_restore_seconds{tier="prod"}`]; v <= 0 {
		t.Errorf("prod time to restore = %v", v)
	}
	if _, ok := got["go_goroutines"]; !ok {
		t.Error("Go collector missing")
	}
}

func TestInstrument(t *testing.T) {
	m := New("test", nil, nil, nil)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	mux.HandleFunc("POST /objects/{kind}/{namespace}/{name}/{action}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("flush through the instrumented writer: %v", err)
		}
	})

	cases := []struct {
		route func(*http.Request) string
		reqs  [][2]string
	}{
		{nil, [][2]string{{"GET", "/objects/kustomizations/a/b"}, {"GET", "/objects/kustomizations/c/d"}, {"POST", "/objects/helmreleases/a/b/suspend"}}},
		{func(r *http.Request) string { _, p := mux.Handler(r); return p }, [][2]string{{"GET", "/no/such/page"}, {"GET", "/events"}}},
	}
	for _, c := range cases {
		h := m.Instrument(mux, c.route)
		for _, rq := range c.reqs {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(rq[0], rq[1], nil))
		}
	}

	got := scrape(t, m.Handler())
	want := map[string]float64{
		`fluxcdui_http_requests_total{code="200",method="GET",route="GET /objects/{kind}/{namespace}/{name}"}`:            2,
		`fluxcdui_http_requests_total{code="403",method="POST",route="POST /objects/{kind}/{namespace}/{name}/{action}"}`: 1,
		`fluxcdui_http_requests_total{code="404",method="GET",route="unmatched"}`:                                         1,
		`fluxcdui_http_requests_total{code="200",method="GET",route="GET /events"}`:                                       1,
		`fluxcdui_http_request_duration_seconds_count{method="GET",route="GET /objects/{kind}/{namespace}/{name}"}`:       2,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	for k := range got {
		if strings.Contains(k, "/no/such/page") || strings.Contains(k, "kustomizations/a/b") {
			t.Errorf("raw path in a label: %s", k)
		}
	}
}

func TestMux(t *testing.T) {
	m := New("test", nil, nil, nil)
	srv := httptest.NewServer(m.Mux())
	defer srv.Close()
	res, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), "fluxcdui_build_info") {
		t.Errorf("GET /metrics = %d", res.StatusCode)
	}
}
