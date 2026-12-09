package web

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/notify"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestHandlersNotify(t *testing.T) {
	var (
		mu     sync.Mutex
		events []notify.WebhookPayload
	)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var ev notify.WebhookPayload
		if err := json.Unmarshal(body, &ev); err != nil {
			t.Errorf("invalid notification %s: %v", body, err)
		}
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}))
	defer hook.Close()
	sink, err := notify.NewWebhookSink(hook.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	n, err := notify.New(notify.Options{Sinks: []notify.Sink{sink}, PublicURL: "https://flux.example.com", Backoff: time.Millisecond, Log: log})
	if err != nil {
		t.Fatal(err)
	}

	broker := store.NewBroker(time.Millisecond)
	auditLog := audit.New(100, nil)
	mgr, err := demo.BuildManager(broker, auditLog, log)
	if err != nil {
		t.Fatal(err)
	}
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{AdminGroups: []string{"k8s-admins"}, OperatorGroups: []string{"k8s-engineers"}})
	rel := release.NewService(demo.Policy(), mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), auditLog, log)
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{
		Version: "test", Actions: true, OIDCEnabled: true, Authorizer: gr, GroupRoles: gr,
		Clusters: mgr, Audit: auditLog, Release: rel, Notifier: n,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	admin := authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}
	eng := authz.Identity{User: "alex", Groups: []string{"k8s-engineers"}}

	mustStatus := func(res *http.Response, body string, want int) {
		t.Helper()
		if res.StatusCode != want {
			t.Fatalf("status = %d, want %d: %s", res.StatusCode, want, body)
		}
	}
	res, body := doAsOIDC(srv, http.MethodPost, "/clusters/prod/freeze", "reason=Release+freeze&duration=2h", admin)
	mustStatus(res, body, http.StatusOK)
	res, body = doAsOIDC(srv, http.MethodPost, "/clusters/prod/unfreeze", "", admin)
	mustStatus(res, body, http.StatusOK)

	toProd := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-api"},
		"from": {"staging"}, "to": {"prod"}, "mode": {"cluster-patch"}}.Encode()
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/execute", toProd, eng)
	mustStatus(res, body, http.StatusAccepted)
	reqs, _ := rel.Requests.List(t.Context())
	if len(reqs) != 1 {
		t.Fatalf("requests = %+v", reqs)
	}
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/requests/"+reqs[0].ID+"/approve", "comment=ship+it", admin)
	mustStatus(res, body, http.StatusOK)

	toStaging := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-api"},
		"from": {"dev"}, "to": {"staging"}, "mode": {"cluster-patch"}}.Encode()
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/execute", toStaging, eng)
	mustStatus(res, body, http.StatusOK)

	n.Close(t.Context())
	mu.Lock()
	defer mu.Unlock()
	var types []string
	for _, ev := range events {
		types = append(types, ev.Type)
	}
	want := []string{notify.TypeFreeze, notify.TypeUnfreeze, notify.TypeRequest, notify.TypeApproval, notify.TypePromotion}
	if !slices.Equal(types, want) {
		t.Fatalf("notified %v, want %v", types, want)
	}
	freeze := events[0]
	if freeze.Cluster != "prod" || freeze.Tier != "prod" || freeze.By != "jared" || freeze.Text != "Release freeze" ||
		freeze.Link != "https://flux.example.com/?cluster=prod" || freeze.Fields["Until"] == "" {
		t.Errorf("freeze event = %+v", freeze)
	}
	approval := events[3]
	if approval.By != "jared" || approval.Fields["Comment"] != "ship it" || approval.Name != "payments-api" ||
		approval.Link != "https://flux.example.com/promotions" {
		t.Errorf("approval event = %+v", approval)
	}
	promo := events[4]
	if promo.Cluster != "staging" || promo.Kind != "OCIRepository" || promo.Version != "1.5.0" || promo.By != "alex" ||
		promo.Link != "https://flux.example.com/?cluster=staging&inspect=ocirepositories/flux-system/payments-api" {
		t.Errorf("promotion event = %+v", promo)
	}
}
