package web

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
)

// scaleBudget is what one page or one release pass may take on a fleet of
// real size. It is loose on purpose (CI machines and -race are slow): the
// test is there to catch a page that goes quadratic, not to benchmark.
const scaleBudget = 3 * time.Second

// TestScaleFleetPages serves the pages a person opens first on a fleet of
// kmbldr's size: two management clusters, each with 103 OCIRepositories,
// 144 Kustomizations and 244 HelmReleases. It logs how long each takes.
func TestScaleFleetPages(t *testing.T) {
	if testing.Short() {
		t.Skip("scale fleet")
	}
	srv, _ := newGateTestServer(t, demo.ScaleFleet)

	timed := func(name string, fn func()) time.Duration {
		t.Helper()
		start := time.Now()
		fn()
		d := time.Since(start)
		t.Logf("%-24s %v", name, d.Round(time.Millisecond))
		if d > scaleBudget {
			t.Errorf("%s took %v, budget %v", name, d, scaleBudget)
		}
		return d
	}

	// The first release pass reads every gated source and HEADs the registry
	// once per held source; later passes reuse the head cache.
	timed("release pass (first)", func() { srv.opts.Release.Reconcile(t.Context()) })
	timed("release pass (again)", func() { srv.opts.Release.Reconcile(t.Context()) })

	timed("buildFleet", func() {
		f := srv.buildFleet(t.Context())
		if got := len(f.Apps); got < 24 {
			t.Errorf("fleet has %d apps, want at least the 24 services", got)
		}
	})

	for _, page := range []struct{ path, want string }{
		{"/", "Fleet map"},
		{"/apps", "svc23"},
		{"/apps/svc07", "Where it runs"},
		{"/apps/svc07/activity?fragment=1", "Controller events"},
		{"/recovery", "Emergency operations"},
		{"/promotions", "svc23-2.0.0-dev1"},
		{"/fragments/promotions", "svc23-2.0.0-dev1"},
		{"/topology", "svc23"},
	} {
		timed("GET "+page.path, func() {
			res, body := doAsOIDC(srv, http.MethodGet, page.path, "", fleetAdmin)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("GET %s = %d", page.path, res.StatusCode)
			}
			if !strings.Contains(body, page.want) {
				t.Errorf("GET %s does not mention %q", page.path, page.want)
			}
		})
	}
}

// BenchmarkScaleFleet times the same pages one by one, for profiling:
//
//	go test ./internal/web -run '^$' -bench ScaleFleet -cpuprofile cpu.out
func BenchmarkScaleFleet(b *testing.B) {
	srv, _ := newGateTestServer(b, demo.ScaleFleet)
	srv.opts.Release.Reconcile(b.Context())
	b.Run("release-pass", func(b *testing.B) {
		for b.Loop() {
			srv.opts.Release.Reconcile(b.Context())
		}
	})
	b.Run("buildFleet", func(b *testing.B) {
		for b.Loop() {
			srv.buildFleet(b.Context())
		}
	})
	for _, path := range []string{"/", "/apps", "/promotions", "/topology"} {
		b.Run(strings.Trim(strings.ReplaceAll(path, "/", "-"), "-")+"page", func(b *testing.B) {
			for b.Loop() {
				doAsOIDC(srv, http.MethodGet, path, "", fleetAdmin)
			}
		})
	}
}
