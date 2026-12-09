package web

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestCompareEnvironments(t *testing.T) {
	srv := newDemoTestServer(t)
	admin := authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}
	viewer := authz.Identity{User: "vic", Groups: []string{"k8s-viewers"}}
	const hr = "/compare?kind=helmreleases&ns=apps&name=payments-api"

	// Without a and b, the first adjacent pair running different versions:
	// dev and staging. The summary covers every cluster.
	res, body := doAsOIDC(srv, http.MethodGet, hr, "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("compare status = %d", res.StatusCode)
	}
	assertContains(t, body, "Across all clusters", "1.5.0", "1.4.2", "1.4.0", "Chart version", "App version",
		`<option value="dev" selected>`, `<option value="staging" selected>`, "Spec diff", "replicaCount: 1", "replicaCount: 2")

	// Explicit staging vs prod: the values in the spec differ, the noise does not show.
	res, body = doAsOIDC(srv, http.MethodGet, hr+"&a=staging&b=prod", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("compare status = %d", res.StatusCode)
	}
	assertContains(t, body, `<option value="prod" selected>`, "bg-emerald-500/15", "bg-red-500/15",
		"replicaCount: 4", "memory: 256Mi", "minAvailable: 3", "Container images", "Load values diff")
	for _, noise := range []string{"resourceVersion:", "managedFields", "observedGeneration", "lastAttemptedRevision"} {
		if strings.Contains(body, noise) {
			t.Errorf("compare page shows %q", noise)
		}
	}

	// Helm values may hold secrets: a viewer is offered nothing, and asking
	// for them directly is refused.
	res, body = doAsOIDC(srv, http.MethodGet, hr+"&a=staging&b=prod", "", viewer)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("viewer compare status = %d", res.StatusCode)
	}
	assertContains(t, body, "you need the inspect permission", "1.4.2", "1.4.0")
	if strings.Contains(body, "Load values diff") {
		t.Error("a viewer is offered the values diff")
	}
	res, body = doAsOIDC(srv, http.MethodGet, hr+"&a=staging&b=prod&part=values", "", viewer)
	if res.StatusCode != http.StatusForbidden {
		t.Errorf("viewer values status = %d, want 403", res.StatusCode)
	}
	if !strings.Contains(body, "not allowed to inspect") {
		t.Errorf("viewer values body = %q", body)
	}
	if cc := res.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("values Cache-Control = %q", cc)
	}

	// An admin passes the gate: the demo store cannot read Helm releases.
	res, body = doAsOIDC(srv, http.MethodGet, hr+"&a=staging&b=prod&part=values", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Errorf("admin values status = %d", res.StatusCode)
	}
	assertContains(t, body, store.ErrReleaseContentUnavailable.Error())

	// OCIRepositories compare their revisions and digests; they manage no workloads.
	res, body = doAsOIDC(srv, http.MethodGet, "/compare?kind=ocirepositories&ns=flux-system&name=payments-api&a=prod", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("OCI compare status = %d", res.StatusCode)
	}
	assertContains(t, body, "1.4.0@sha256:00112233445566778899", "1.4.2@sha256:99887766554433221100", `<option value="prod" selected>`)
	if strings.Contains(body, "Container images") || strings.Contains(body, "Helm values diff") {
		t.Error("OCIRepository comparison shows workload images or Helm values")
	}

	// An object in a single cluster has nothing to compare with.
	_, body = doAsOIDC(srv, http.MethodGet, "/compare?kind=kustomizations&ns=flux-system&name=billing-app", "", admin)
	assertContains(t, body, "runs in a single cluster")

	res, _ = doAsOIDC(srv, http.MethodGet, "/compare?kind=nope&ns=a&name=b", "", admin)
	if res.StatusCode != http.StatusBadRequest {
		t.Errorf("unknown kind status = %d, want 400", res.StatusCode)
	}

	// Entry points: the promotions matrix and the drawer.
	_, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", admin)
	assertContains(t, body, "/compare?kind=helmreleases&ns=apps&name=payments-api")
	_, body = doAsOIDC(srv, http.MethodGet, "/objects/helmreleases/apps/payments-api?cluster=prod", "", admin)
	assertContains(t, body, "/compare?kind=helmreleases&ns=apps&name=payments-api&a=prod")
}

func TestPickCompared(t *testing.T) {
	envs := func(revs ...string) []compareEnv {
		var out []compareEnv
		for i, r := range revs {
			e := compareEnv{Revision: r, Present: r != ""}
			e.Info.Name = string(rune('a' + i))
			out = append(out, e)
		}
		return out
	}
	presentOf := func(es []compareEnv) []int {
		var p []int
		for i, e := range es {
			if e.Present {
				p = append(p, i)
			}
		}
		return p
	}
	for _, tc := range []struct {
		name   string
		revs   []string
		a, b   string
		wa, wb int
		ok     bool
	}{
		{name: "first differing adjacent pair", revs: []string{"1", "1", "2"}, wa: 1, wb: 2, ok: true},
		{name: "all equal: first two", revs: []string{"1", "1", "1"}, wa: 0, wb: 1, ok: true},
		{name: "skips clusters without the object", revs: []string{"1", "", "2"}, wa: 0, wb: 2, ok: true},
		{name: "a only: next cluster", revs: []string{"1", "2", "3"}, a: "b", wa: 1, wb: 2, ok: true},
		{name: "a only, last: previous cluster", revs: []string{"1", "2", "3"}, a: "c", wa: 2, wb: 1, ok: true},
		{name: "b only: previous cluster", revs: []string{"1", "2", "3"}, b: "b", wa: 0, wb: 1, ok: true},
		{name: "explicit", revs: []string{"1", "2", "3"}, a: "c", b: "a", wa: 2, wb: 0, ok: true},
		{name: "same cluster twice", revs: []string{"1", "2", "3"}, a: "b", b: "b", wa: 1, wb: 2, ok: true},
		{name: "unknown cluster ignored", revs: []string{"1", "2"}, a: "zz", wa: 0, wb: 1, ok: true},
		{name: "single cluster", revs: []string{"1", ""}, ok: false},
	} {
		es := envs(tc.revs...)
		a, b, ok := pickCompared(es, presentOf(es), tc.a, tc.b)
		if ok != tc.ok || (ok && (a != tc.wa || b != tc.wb)) {
			t.Errorf("%s: pickCompared = %d, %d, %v; want %d, %d, %v", tc.name, a, b, ok, tc.wa, tc.wb, tc.ok)
		}
	}
}

func TestCleanSpecYAML(t *testing.T) {
	const in = `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  annotations:
    reconcile.fluxcd.io/requestedAt: "2026-12-01T10:00:00Z"
  creationTimestamp: "2026-01-01T00:00:00Z"
  generation: 7
  labels:
    team: payments
  managedFields: []
  name: web
  namespace: apps
  ownerReferences:
  - kind: Kustomization
    name: apps
  resourceVersion: "123"
  uid: 0000-1111
spec:
  interval: 10m
status:
  observedGeneration: 7
`
	got, err := cleanSpecYAML(in)
	if err != nil {
		t.Fatal(err)
	}
	const want = `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  labels:
    team: payments
  name: web
  namespace: apps
spec:
  interval: 10m
`
	if got != want {
		t.Errorf("cleanSpecYAML =\n%s\nwant\n%s", got, want)
	}
}

func TestSplitRevision(t *testing.T) {
	for rev, want := range map[string][2]string{
		"1.4.2@sha256:abc":  {"1.4.2", "sha256:abc"},
		"main@sha1:7c4e91a": {"main", "sha1:7c4e91a"},
		"1.4.2+abcdef":      {"1.4.2", "abcdef"},
		"1.5.0":             {"1.5.0", ""},
		"sha256:abc":        {"", "sha256:abc"},
		"":                  {"", ""},
	} {
		if v, d := splitRevision(rev); v != want[0] || d != want[1] {
			t.Errorf("splitRevision(%q) = %q, %q; want %q, %q", rev, v, d, want[0], want[1])
		}
	}
}

func TestCompareFieldsHighlightsDifferences(t *testing.T) {
	a := &compareEnv{State: flux.StateReady, Revision: "1.4.2", detail: flux.Detail{Fields: []flux.Field{
		{Label: "Chart", Value: "payments-api"}, {Label: "Deployed chart", Value: "1.4.2", Mono: true}, {Label: "Only A", Value: "x"},
	}}}
	b := &compareEnv{State: flux.StateFailed, Revision: "1.4.0", detail: flux.Detail{Fields: []flux.Field{
		{Label: "Chart", Value: "payments-api"}, {Label: "Deployed chart", Value: "1.4.0", Mono: true}, {Label: "Only B", Value: "y"},
	}}}
	fields, changed := compareFields(a, b)
	got := map[string]compareField{}
	for _, f := range fields {
		got[f.Label] = f
	}
	// State, deployed chart, only A, only B. The deployed chart is the
	// revision: no separate revision line.
	if changed != 4 {
		t.Errorf("changed = %d, want 4: %+v", changed, fields)
	}
	if _, ok := got["Revision"]; ok {
		t.Errorf("revision shown twice: %+v", fields)
	}
	if got["Chart"].Differs || !got["Deployed chart"].Differs || !got["State"].Differs {
		t.Errorf("fields = %+v", fields)
	}
	if f := got["Only B"]; f.A != "" || f.B != "y" || !f.Differs {
		t.Errorf("field only in B = %+v", f)
	}
}
