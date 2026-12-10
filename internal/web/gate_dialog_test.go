package web

import (
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// A fix kmbldr just pushed: dev2 pulled it after the build was made (its
// registry dates nothing, so that proves it) but has not soaked it. The release dialog says so, lets an admin release it
// at once with a reason (audited as break-glass) and tells anyone else
// when it opens.
func TestGateDialogBreakGlass(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	if _, err := g.PushBuild(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	srv.opts.Release.InvalidateHeadCache()
	const name = "payments-2.0.0-dev1"
	operator := authz.Identity{User: "olu", Groups: []string{"k8s-engineers"}}
	preview := "/promotions/preview?kind=ocirepositories&ns=flux-system&name=" + name + "&to=" + demo.GatePrimary

	_, body := doAsOIDC(srv, http.MethodGet, preview, "", fleetAdmin)
	assertContains(t, body, "data-break-glass", `name="reason"`, "✓ Proof: the backup pulled its build", "this one was first seen",
		"⏳ Soak: payments-2.0.0-dev2 (2.0.0-dev2@", "of the required 1m15s")
	_, body = doAsOIDC(srv, http.MethodGet, preview, "", operator)
	assertContains(t, body, "data-gate-wait", "Release opens once dev2 proves this build", "only an admin can release it before then")
	if strings.Contains(body, "data-break-glass") {
		t.Fatal("an operator is offered the break-glass release")
	}

	form := func(extra url.Values) string {
		v := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {name}, "to": {demo.GatePrimary}, "mode": {"freeze-gate"}}
		for k, vs := range extra {
			v[k] = vs
		}
		return v.Encode()
	}
	held := func() bool {
		cl, _ := g.Manager.Get(demo.GatePrimary)
		info, err := cl.Store.OCIRepo(ctx, "flux-system", name)
		return err == nil && info.Suspended && info.GateHold != nil && info.GateHold.State == store.GateStateHeld
	}

	for _, c := range []struct {
		who    authz.Identity
		extra  url.Values
		status int
		want   string
	}{
		{fleetAdmin, nil, http.StatusConflict, "has been healthy in dev2 for"},
		{operator, url.Values{"override_gates": {"1"}, "reason": {"fix"}}, http.StatusForbidden, "Only admins may release a build before dev2 proves it"},
		{fleetAdmin, url.Values{"override_gates": {"1"}, "reason": {"  "}}, http.StatusBadRequest, "Give the reason for releasing now"},
	} {
		res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form(c.extra), c.who)
		if res.StatusCode != c.status || !strings.Contains(body, c.want) {
			t.Fatalf("%s %v: %d %s", c.who.User, c.extra, res.StatusCode, body)
		}
		if !held() {
			t.Fatalf("%s %v released the gate", c.who.User, c.extra)
		}
	}

	res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute",
		form(url.Values{"override_gates": {"1"}, "reason": {"checkout is down in dev1,\n fix c2 cannot wait"}}), fleetAdmin)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "BREAK-GLASS (payments-2.0.0-dev2") ||
		!strings.Contains(body, "reason: checkout is down in dev1, fix c2 cannot wait): Released freeze-gate") {
		t.Fatalf("break-glass release: %d %s", res.StatusCode, body)
	}
	if held() {
		t.Fatal("the break-glass release left the gate held")
	}
	entries := srv.opts.Audit.List(demo.GatePrimary, 5)
	if len(entries) == 0 || entries[0].User != fleetAdmin.User || !strings.HasPrefix(entries[0].Detail, "BREAK-GLASS (") {
		t.Fatalf("audit: %+v", entries)
	}
}
