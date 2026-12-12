package web

import (
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// releasedTo reports whether the primary's source is fetching digest, or was
// already held again on it (the demo fetches at once).
func releasedTo(t *testing.T, g *demo.GateDemo, name, digest string) bool {
	t.Helper()
	cl, _ := g.Manager.Get(demo.GatePrimary)
	info, err := cl.Store.OCIRepo(t.Context(), "flux-system", name)
	if err != nil || info.GateHold == nil {
		return false
	}
	return info.Digest == digest || info.GateHold.State == store.GateStateReleasing && info.GateHold.TargetDigest == digest
}

// A fix kmbldr just pushed: dev2 pulled it after the build was made (its
// registry dates nothing, so that proves it) but has not soaked it. The release dialog says so, lets an admin release it
// at once with a reason (audited as break-glass) and tells anyone else
// when it opens.
func TestGateDialogBreakGlass(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	if _, err := g.PushUndatedBuild(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	srv.opts.Release.InvalidateHeadCache()
	const name = "payments-2.0.0-dev1"
	operator := authz.Identity{User: "olu", Groups: []string{"k8s-engineers"}}
	preview := "/promotions/preview?kind=ocirepositories&ns=flux-system&name=" + name + "&to=" + demo.GatePrimary

	_, body := doAsOIDC(srv, http.MethodGet, preview, "", fleetAdmin)
	assertContains(t, body, "data-break-glass", `name="reason"`, "✓ Proof: the backup pulled its build", "this one was first seen",
		"⏳ Soak: payments-2.0.0-dev2 (2.0.0-dev2@", "of the required 1m15s")
	// The dialog is often taller than the screen: Close sits in the header,
	// above the part that scrolls, and the break-glass box and the release
	// button sit in the actions pinned to the bottom of it.
	scroll, actions := strings.Index(body, "data-modal-body"), strings.Index(body, "data-modal-actions")
	closeBtn := strings.Index(body, `data-close-modal aria-label="Close"`)
	if scroll < 0 || actions < scroll || closeBtn < 0 || closeBtn > scroll {
		t.Fatalf("dialog layout: close at %d, scrolling body at %d, pinned actions at %d", closeBtn, scroll, actions)
	}
	for _, want := range []string{"data-break-glass", `value="freeze-gate"`} {
		if i := strings.Index(body, want); i < actions {
			t.Fatalf("%s is not in the pinned actions", want)
		}
	}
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

	plan, err := srv.opts.Release.Plan(ctx, "ocirepositories", "flux-system", name, "", demo.GatePrimary)
	if err != nil || plan.PendingDigest == "" {
		t.Fatalf("no build waiting: %v", err)
	}
	pending := plan.PendingDigest
	res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute",
		form(url.Values{"override_gates": {"1"}, "reason": {"checkout is down in dev1,\n fix c2 cannot wait"}}), fleetAdmin)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "BREAK-GLASS (payments-2.0.0-dev2") ||
		!strings.Contains(body, "reason: checkout is down in dev1, fix c2 cannot wait): Released freeze-gate") {
		t.Fatalf("break-glass release: %d %s", res.StatusCode, body)
	}
	if !releasedTo(t, g, name, pending) {
		t.Fatalf("the break-glass release did not fetch the waiting build %s", pending)
	}
	entries := srv.opts.Audit.List(demo.GatePrimary, 5)
	if len(entries) == 0 || entries[0].User != fleetAdmin.User || !strings.HasPrefix(entries[0].Detail, "BREAK-GLASS (") {
		t.Fatalf("audit: %+v", entries)
	}
}

// Nothing waits for dev1's inventory: its tag holds the build it runs. The
// dialog offers no release, and the server refuses one, break-glass or not,
// so no verification of an unchanged build starts.
func TestGateDialogNothingToRelease(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	const name = "inventory-1.0.0-dev1"
	_, body := doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name="+name+"&to="+demo.GatePrimary, "", fleetAdmin)
	assertContains(t, body, "data-nothing-to-release", "Nothing to release: dev1 already runs the build its tag holds")
	for _, offered := range []string{`value="freeze-gate"`, "data-break-glass", "data-freeze-gate-preview", " bump</span>", "After promotion", "Proposed Target Manifest"} {
		if strings.Contains(body, offered) {
			t.Fatalf("the dialog offers %s with nothing to release", offered)
		}
	}
	if _, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", fleetAdmin); strings.Contains(body, "Manual release…") {
		t.Fatal("the matrix offers a manual release with nothing to release")
	}

	held := func() bool {
		cl, _ := g.Manager.Get(demo.GatePrimary)
		info, err := cl.Store.OCIRepo(ctx, "flux-system", name)
		return err == nil && info.Suspended && info.GateHold != nil && info.GateHold.State == store.GateStateHeld
	}
	for _, extra := range []url.Values{nil, {"override_gates": {"1"}, "reason": {"just to be sure"}}} {
		v := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {name}, "to": {demo.GatePrimary}, "mode": {"freeze-gate"}}
		for k, vs := range extra {
			v[k] = vs
		}
		res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", v.Encode(), fleetAdmin)
		if res.StatusCode != http.StatusConflict || !strings.Contains(body, "Nothing to release: dev1 already runs the build its tag holds") || !held() {
			t.Fatalf("%v: %d %s (held %v)", extra, res.StatusCode, body, held())
		}
	}
	if rs, _ := srv.opts.Release.Rollouts.List(ctx); len(rs) != 0 {
		t.Fatalf("a verification of nothing started: %+v", rs)
	}
}

// In a frozen cluster the dialog says what the server allows, by stage and
// by role: on an approval stage anyone allowed to request may request, and
// the approved request waits for the freeze to end (no one can override
// it there); elsewhere only an admin can override the freeze.
func TestGateDialogFrozenCluster(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	for _, app := range []string{"gitlab", "payments"} {
		if _, err := g.PushBuild(ctx, app); err != nil {
			t.Fatal(err)
		}
	}
	srv.opts.Release.InvalidateHeadCache()
	if _, err := g.Manager.FreezeWith(ctx, demo.GatePrimary, cluster.FreezeOptions{Reason: "change freeze", By: "ops"}); err != nil {
		t.Fatal(err)
	}
	operator := authz.Identity{User: "olu", Groups: []string{"k8s-engineers"}}
	preview := func(name string, who authz.Identity) string {
		_, body := doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name="+name+"&to="+demo.GatePrimary, "", who)
		return body
	}
	refuse := func(body string, said ...string) {
		t.Helper()
		for _, s := range said {
			if strings.Contains(body, s) {
				t.Fatalf("the dialog says %q", s)
			}
		}
	}

	// Approval stage: the same for an admin and an operator.
	for _, who := range []authz.Identity{fleetAdmin, operator} {
		body := preview("gitlab-1.0.0-dev1", who)
		assertContains(t, body, "you can request it now, but once approved it waits for the freeze on dev1 to end",
			"data-frozen-request", "dev1 is frozen: the request can be approved now, and it is made once the freeze ends",
			"Request Gate Release (dev1)", "and for the freeze to end.")
		refuse(body, "Only an admin can", "needs an admin", "emergency override", `name="override_freeze"`, "release it with break-glass from its card")
	}
	form := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"gitlab-1.0.0-dev1"}, "to": {demo.GatePrimary}, "mode": {"freeze-gate"}}.Encode()
	if res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, operator); res.StatusCode != http.StatusAccepted {
		t.Fatalf("an operator's request in a freeze: %d %s", res.StatusCode, body)
	}

	// No approval: an admin may override the freeze, an operator may not.
	body := preview("payments-2.0.0-dev1", fleetAdmin)
	assertContains(t, body, "or confirm an emergency override below", `name="override_freeze"`)
	refuse(body, "Only an admin can", "needs an admin", "data-frozen-request")
	body = preview("payments-2.0.0-dev1", operator)
	assertContains(t, body, "Unfreeze dev1 before promoting; an emergency override needs an admin", "Only an admin can promote into a frozen cluster")
	refuse(body, "confirm an emergency override below", `name="override_freeze"`, "data-frozen-request")
}

// A request in an approval stage, approved, waits for dev2 to soak the
// build: its card offers admins (and only them) a break-glass release with
// a reason.
func TestRequestBreakGlass(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	if _, err := g.PushBuild(ctx, "gitlab"); err != nil {
		t.Fatal(err)
	}
	srv.opts.Release.InvalidateHeadCache()
	const name = "gitlab-1.0.0-dev1"
	operator := authz.Identity{User: "olu", Groups: []string{"k8s-engineers"}}
	// The dialog says how to get an unproven fix out on an approval stage.
	_, body := doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name="+name+"&to="+demo.GatePrimary, "", fleetAdmin)
	assertContains(t, body, "data-gate-request-wait", "Request it now: once approved, it waits for dev2 to prove and soak it",
		"an admin can release it with break-glass from its card under Releases", "Request Gate Release (dev1)")
	form := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {name}, "to": {demo.GatePrimary}, "mode": {"freeze-gate"}}.Encode()
	if res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, fleetAdmin); res.StatusCode != http.StatusAccepted {
		t.Fatalf("request: %d %s", res.StatusCode, body)
	}
	reqs, _ := srv.opts.Release.Requests.List(ctx)
	if len(reqs) != 1 {
		t.Fatalf("requests: %+v", reqs)
	}
	id := reqs[0].ID
	// Before approval, its card says approving will not release it yet.
	_, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", operator)
	assertContains(t, body, "data-request-after", "⏳ Once approved, it waits: gitlab-1.0.0-dev2 (1.0.0-dev2@",
		"If it cannot wait, an admin can then release it with break-glass.")
	res, body := doAsOIDC(srv, http.MethodPost, "/promotions/requests/"+id+"/approve", "comment=ok", fleetAdmin)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "Approved; waiting:") {
		t.Fatalf("approve: %d %s", res.StatusCode, body)
	}

	_, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", fleetAdmin)
	assertContains(t, body, "data-request-break-glass", `hx-post="/promotions/requests/`+id+`/break-glass"`, "Break-glass: release now")
	if _, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", operator); strings.Contains(body, "data-request-break-glass") {
		t.Fatal("an operator is offered break-glass on a request")
	}

	held := func() bool {
		cl, _ := g.Manager.Get(demo.GatePrimary)
		info, err := cl.Store.OCIRepo(ctx, "flux-system", name)
		return err == nil && info.Suspended && info.GateHold != nil && info.GateHold.State == store.GateStateHeld
	}
	for _, c := range []struct {
		who    authz.Identity
		reason string
		status int
		want   string
	}{
		{operator, "fix", http.StatusForbidden, "Only admins may release an approved request before its gates allow it"},
		{fleetAdmin, "", http.StatusBadRequest, "Give the reason for releasing now"},
	} {
		res, body := doAsOIDC(srv, http.MethodPost, "/promotions/requests/"+id+"/break-glass", url.Values{"reason": {c.reason}}.Encode(), c.who)
		if res.StatusCode != c.status || !strings.Contains(body, c.want) || !held() {
			t.Fatalf("%s %q: %d %s (held %v)", c.who.User, c.reason, res.StatusCode, body, held())
		}
	}
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/requests/"+id+"/break-glass", "reason=gitlab+is+down+in+dev1", fleetAdmin)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "BREAK-GLASS by ada (") || !strings.Contains(body, "reason: gitlab is down in dev1): Released freeze-gate") ||
		!releasedTo(t, g, name, reqs[0].TargetDigest) {
		t.Fatalf("break-glass: %d %s (released %v)", res.StatusCode, body, releasedTo(t, g, name, reqs[0].TargetDigest))
	}
	if got, _ := srv.opts.Release.Requests.Get(ctx, id); got.Status != release.RequestExecuted {
		t.Fatalf("request is %s", got.Status)
	}
}
