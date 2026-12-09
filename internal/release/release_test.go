package release_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func dur(d time.Duration) metav1.Duration { return metav1.Duration{Duration: d} }

func newService(t *testing.T, p *release.Policy) (*release.Service, *cluster.Manager, *audit.Log) {
	t.Helper()
	if err := p.Normalize(); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(store.NewBroker(time.Millisecond), nil, log)
	if err != nil {
		t.Fatal(err)
	}
	al := audit.New(100, nil)
	return release.NewService(p, mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), al, log), mgr, al
}

// ociTag returns the tag an OCIRepository is pinned to in a cluster.
func ociTag(t *testing.T, mgr *cluster.Manager, clusterName, name string) string {
	t.Helper()
	cl, _ := mgr.Get(clusterName)
	k, _ := flux.KindByID("ocirepositories")
	y, err := cl.Store.ObjectYAML(context.Background(), k, "flux-system", name)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(y, "\n") {
		if t := strings.TrimSpace(line); strings.HasPrefix(t, "tag:") {
			return strings.Trim(strings.TrimSpace(strings.TrimPrefix(t, "tag:")), `"`)
		}
	}
	return ""
}

func prodPolicy(minApprovals int, soak time.Duration) *release.Policy {
	return &release.Policy{Pipelines: []release.Pipeline{{
		Name: "apps",
		Stages: []release.Stage{
			{Cluster: "dev"},
			{Cluster: "staging", Soak: dur(time.Minute)},
			{Cluster: "prod", Soak: dur(soak), Approval: release.Approval{Required: true, MinApprovals: minApprovals, Groups: []string{"k8s-admins"}}},
		},
	}}}
}

func TestApprovalFlow(t *testing.T) {
	ctx := context.Background()
	svc, mgr, al := newService(t, prodPolicy(2, 30*time.Minute))

	plan, err := svc.Exec.Plan(ctx, "ocirepositories", "flux-system", "payments-api", "staging", "prod")
	if err != nil {
		t.Fatal(err)
	}
	g := svc.Gate(ctx, plan)
	if !g.NeedsApproval() {
		t.Fatal("prod should need approval")
	}
	if !g.SoakMet() {
		t.Fatalf("1.4.2 is healthy in staging for 42m, soak 30m: %s", g.SoakStatus(plan.FromVersion, plan.FromCluster))
	}

	alex := authz.Identity{User: "alex", Groups: []string{"k8s-engineers"}}
	jared := authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}
	sam := authz.Identity{User: "sam", Groups: []string{"/k8s-admins"}}

	req, created, err := svc.Request(ctx, plan, release.ModeClusterPatch, g, alex, "")
	if err != nil || !created {
		t.Fatalf("Request = %v, %v", created, err)
	}
	if again, created, _ := svc.Request(ctx, plan, release.ModeClusterPatch, g, alex, ""); created || again.ID != req.ID {
		t.Fatal("a second request for the same version must return the open one")
	}

	if _, _, err := svc.Approve(ctx, req.ID, alex, ""); err == nil {
		t.Fatal("the requester must not approve their own request")
	}
	if _, _, err := svc.Approve(ctx, req.ID, authz.Identity{User: "bob", Groups: []string{"k8s-engineers"}}, ""); err == nil {
		t.Fatal("approvers must be in the stage's approval groups")
	}
	r, _, err := svc.Approve(ctx, req.ID, jared, "looks good")
	if err != nil || r.Status != release.RequestPending {
		t.Fatalf("first approval: %v %v", r.Status, err)
	}
	if _, _, err := svc.Approve(ctx, req.ID, jared, ""); err == nil {
		t.Fatal("one user's approval counts once")
	}
	if got := ociTag(t, mgr, "prod", "payments-api"); got == "1.4.2" {
		t.Fatal("promoted before the second approval")
	}
	r, msg, err := svc.Approve(ctx, req.ID, sam, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != release.RequestExecuted {
		t.Fatalf("status after 2/2 = %s (%s)", r.Status, msg)
	}
	if got := ociTag(t, mgr, "prod", "payments-api"); got != "1.4.2" {
		t.Fatalf("prod tag = %q, want 1.4.2", got)
	}
	var promoted bool
	for _, e := range al.List("prod", 0) {
		if e.Action == "promote" && e.Status == audit.StatusOK && strings.Contains(e.User, "approved by jared, sam") {
			promoted = true
		}
	}
	if !promoted {
		t.Fatalf("audit lacks the approved promotion: %+v", al.List("prod", 0))
	}
}

func TestApprovedRequestWaitsForSoakAndExpires(t *testing.T) {
	ctx := context.Background()
	svc, mgr, _ := newService(t, prodPolicy(1, 48*time.Hour))
	plan, err := svc.Exec.Plan(ctx, "ocirepositories", "flux-system", "payments-api", "staging", "prod")
	if err != nil {
		t.Fatal(err)
	}
	g := svc.Gate(ctx, plan)
	if g.SoakMet() {
		t.Fatal("42m of health must not meet a 48h soak")
	}
	req, _, err := svc.Request(ctx, plan, "", g, authz.Identity{User: "alex"}, "")
	if err != nil {
		t.Fatal(err)
	}
	r, msg, err := svc.Approve(ctx, req.ID, authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != release.RequestApproved || !strings.Contains(msg, "of the required 2d") {
		t.Fatalf("approved request should wait for the soak: %s %q", r.Status, msg)
	}
	if got := ociTag(t, mgr, "prod", "payments-api"); got == "1.4.2" {
		t.Fatal("promoted before the soak passed")
	}

	// A newer request for the same object and stage supersedes it.
	plan2 := *plan
	plan2.FromVersion = "1.4.3"
	if _, _, err := svc.Request(ctx, &plan2, "", g, authz.Identity{User: "alex"}, ""); err != nil {
		t.Fatal(err)
	}
	if old, _ := svc.Requests.Get(ctx, req.ID); old.Status != release.RequestSuperseded {
		t.Fatalf("old request = %s, want superseded", old.Status)
	}

	svc.SetClock(func() time.Time { return time.Now().Add(73 * time.Hour) })
	svc.Tick(ctx)
	all, _ := svc.Requests.List(ctx)
	for _, r := range all {
		if r.Version == "1.4.3" && r.Status != release.RequestExpired {
			t.Fatalf("request after 73h = %s, want expired", r.Status)
		}
	}
}

func TestPolicyLookup(t *testing.T) {
	p := &release.Policy{Pipelines: []release.Pipeline{
		{Name: "infra", Match: release.Match{Kinds: []string{"Kustomization", "OCIRepository"}, Names: []string{"platform-*"}}, Stages: []release.Stage{{Cluster: "dev"}, {Cluster: "prod"}}},
		{Name: "apps", Match: release.Match{Namespaces: []string{"apps", "flux-system"}}, Stages: []release.Stage{{Cluster: "dev1"}, {Cluster: "dev2", AutoPromote: true}, {Cluster: "prod"}}},
	}}
	if err := p.Normalize(); err != nil {
		t.Fatal(err)
	}
	if ref, ok := p.Lookup("ocirepositories", sourcev1.OCIRepositoryKind, "flux-system", "platform-manifests", "prod", nil); !ok || ref.Pipeline.Name != "infra" {
		t.Fatalf("platform-manifests -> %+v %v", ref, ok)
	}
	ref, ok := p.Lookup("helmreleases", "HelmRelease", "apps", "payments-api", "dev2", nil)
	if !ok || ref.Pipeline.Name != "apps" || ref.Index != 1 || !ref.Stage().AutoPromote {
		t.Fatalf("payments-api in dev2 -> %+v %v", ref, ok)
	}
	if _, ok := p.Lookup("helmreleases", "HelmRelease", "apps", "payments-api", "dev2", map[string]string{release.AnnotationPipeline: "none"}); ok {
		t.Fatal(`pipeline annotation "none" must opt out`)
	}
	if ref, ok := p.Lookup("helmreleases", "HelmRelease", "other", "x", "prod", map[string]string{release.AnnotationPipeline: "infra"}); !ok || ref.Pipeline.Name != "infra" {
		t.Fatal("pipeline annotation must select a pipeline by name")
	}
	if ref.Stage().Verify.Timeout.Duration != 10*time.Minute || !ref.Stage().Verify.RollbackEnabled() || ref.Stage().Mode != release.ModeClusterPatch {
		t.Fatalf("defaults not applied: %+v", ref.Stage())
	}
	bad := &release.Policy{Pipelines: []release.Pipeline{{Name: "x", Stages: []release.Stage{{Cluster: "a"}, {Cluster: "a", Mode: "teleport"}}}}}
	if err := bad.Normalize(); err == nil {
		t.Fatal("duplicate cluster and unknown mode must be rejected")
	}
}
