// Package demo builds a rich multi-cluster (dev, staging, prod) in-memory Flux
// fleet so fluxcd-ui can be previewed locally with --demo without a cluster.
package demo

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"strings"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// BuildManager creates a 3-cluster (dev, staging, prod) Manager populated with
// realistic OCI + SemVer resources, multi-hop failure chains, Image Automation,
// Notifications, and Flux Operator CRDs.
func BuildManager(broker *store.Broker, auditLog *audit.Log, log *slog.Logger) (*cluster.Manager, error) {
	mgr := cluster.NewManager(broker, log)

	specs := []struct {
		cfg     cluster.ClusterConfig
		objects []client.Object
	}{
		{
			cfg: cluster.ClusterConfig{
				Name: "dev", DisplayName: "Dev (us-west)", Tier: "dev", Order: 1,
				OCITag: "dev", GitRepo: "jaredpricedev/fleet-infra", GitBranch: "main", GitPath: "clusters/dev/",
			},
			objects: devFixtures(),
		},
		{
			cfg: cluster.ClusterConfig{
				Name: "staging", DisplayName: "Staging (us-east)", Tier: "staging", Order: 2,
				OCITag: "staging", GitRepo: "jaredpricedev/fleet-infra", GitBranch: "main", GitPath: "clusters/staging/",
			},
			objects: stagingFixtures(),
		},
		{
			cfg: cluster.ClusterConfig{
				Name: "prod", DisplayName: "Production (us-east)", Tier: "prod", Order: 3,
				OCITag: "prod", GitRepo: "jaredpricedev/fleet-infra", GitBranch: "main", GitPath: "clusters/prod/",
			},
			objects: prodFixtures(),
		},
	}

	installed := make([]string, 0, len(flux.Kinds))
	for _, k := range flux.Kinds {
		installed = append(installed, k.ID)
	}

	// The fleet shares one registry: a tag has the same digest everywhere,
	// so a promoted tag must store the digest the other clusters show.
	digests := map[string]string{}
	for _, sp := range specs {
		for _, o := range sp.objects {
			if oci, ok := o.(*sourcev1.OCIRepository); ok && oci.Status.Artifact != nil {
				if ver, dig, ok := strings.Cut(oci.Status.Artifact.Revision, "@"); ok {
					digests[oci.Spec.URL+":"+ver] = dig
				}
			}
		}
	}

	for _, sp := range specs {
		scheme, err := flux.NewScheme()
		if err != nil {
			return nil, err
		}
		if err := corev1.AddToScheme(scheme); err != nil {
			return nil, err
		}
		setDemoValues(sp.cfg.Name, sp.objects)
		markAppliedBy(sp.cfg.Name, sp.objects)
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sp.objects...).Build()
		st := store.New(c, broker, installed...)
		clusterName := sp.cfg.Name
		st.OnPatch(func(ctx context.Context, c client.Client, ref store.ObjectRef) {
			simulateControllers(ctx, c, clusterName, ref, digests)
			broker.Notify(store.TopicChanged, "ocirepositories", "helmreleases")
		})
		mgr.Add(sp.cfg, st, nil)
	}

	if auditLog != nil {
		auditLog.Record(audit.Entry{
			Time: time.Now().Add(-42 * time.Minute), User: "jared", Groups: []string{"k8s-admins", "k8s-engineers"},
			Cluster: "staging", Action: "promote", Target: "OCIRepository flux-system/payments-api",
			Detail: "1.4.1 -> 1.4.2 via OCI re-tag (staging)", Status: audit.StatusOK,
		})
		auditLog.Record(audit.Entry{
			Time: time.Now().Add(-18 * time.Minute), User: "alex", Groups: []string{"k8s-engineers"},
			Cluster: "dev", Action: "reconcile-with-source", Target: "HelmRelease apps/checkout-ui",
			Detail: "OCIRepository flux-system/checkout-ui -> HelmRelease apps/checkout-ui", Status: audit.StatusOK,
		})
		auditLog.Record(audit.Entry{
			Time: time.Now().Add(-6 * time.Minute), User: "alex", Groups: []string{"k8s-engineers"},
			Cluster: "prod", Action: "promote", Target: "OCIRepository flux-system/payments-api",
			Detail: "Production promotion requires k8s-admins group", Status: audit.StatusDenied,
			Error: "operator group cannot promote prod",
		})
	}
	return mgr, nil
}

// Policy is the demo fleet's release policy: a version that passed dev
// (healthy for a minute) is promoted to staging automatically, and
// production promotions need an approval after 30 minutes in staging.
func Policy() *release.Policy {
	p := &release.Policy{Pipelines: []release.Pipeline{{
		Name:  "apps",
		Match: release.Match{Kinds: []string{"OCIRepository"}},
		Stages: []release.Stage{
			{Cluster: "dev"},
			{
				Cluster: "staging", AutoPromote: true, Soak: metav1.Duration{Duration: time.Minute},
				Verify: release.Verify{FailureGrace: metav1.Duration{Duration: 30 * time.Second}},
			},
			{Cluster: "prod", Soak: metav1.Duration{Duration: 30 * time.Minute}, Approval: release.Approval{Required: true, MinApprovals: 1}},
		},
	}}, FreezeWindows: []release.FreezeWindow{
		{Name: "weekend", Reason: "No production changes over the weekend", Tiers: []string{"prod"}, Start: "Fri 16:00", End: "Mon 08:00", Timezone: "America/New_York"},
		{Name: "year-end", Reason: "Year-end change freeze", Tiers: []string{"prod", "staging"}, Namespaces: []string{"apps"}, From: "2026-12-23 18:00", Until: "2027-01-04 08:00", Timezone: "America/New_York"},
	}}
	_ = p.Normalize()
	return p
}

func readyCond(msg string, ago time.Duration) []metav1.Condition {
	return []metav1.Condition{{
		Type: meta.ReadyCondition, Status: metav1.ConditionTrue, Reason: "ReconciliationSucceeded",
		Message: msg, LastTransitionTime: metav1.NewTime(time.Now().Add(-ago)),
	}}
}

func failCond(reason, msg string, ago time.Duration) []metav1.Condition {
	return []metav1.Condition{{
		Type: meta.ReadyCondition, Status: metav1.ConditionFalse, Reason: reason,
		Message: msg, LastTransitionTime: metav1.NewTime(time.Now().Add(-ago)),
	}}
}

func ociRepo(ns, name, url, semver, rev string, conds []metav1.Condition) *sourcev1.OCIRepository {
	o := &sourcev1.OCIRepository{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Generation: 3},
		Spec: sourcev1.OCIRepositorySpec{
			URL:       url,
			Interval:  metav1.Duration{Duration: 5 * time.Minute},
			Reference: &sourcev1.OCIRepositoryRef{SemVer: semver},
		},
		Status: sourcev1.OCIRepositoryStatus{
			ObservedGeneration: 3,
			Conditions:         conds,
		},
	}
	if rev != "" {
		o.Status.Artifact = &meta.Artifact{
			Revision:       rev,
			Digest:         "sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
			LastUpdateTime: metav1.NewTime(time.Now().Add(-4 * time.Minute)),
		}
		// The artifact arrived when the repository last became Ready.
		if len(conds) > 0 {
			o.Status.Artifact.LastUpdateTime = conds[0].LastTransitionTime
		}
	}
	return o
}

func helmRel(ns, name, chart, ociName, ver, appVer string, conds []metav1.Condition, history helmv2.Snapshots, deps ...meta.DependencyReference) *helmv2.HelmRelease {
	return &helmv2.HelmRelease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Generation: 4},
		Spec: helmv2.HelmReleaseSpec{
			Interval:  metav1.Duration{Duration: 10 * time.Minute},
			ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: "OCIRepository", Namespace: "flux-system", Name: ociName},
			DependsOn: deps,
		},
		Status: helmv2.HelmReleaseStatus{
			ObservedGeneration:    4,
			Conditions:            conds,
			LastAttemptedRevision: ver,
			History:               history,
			Inventory: &helmv2.ResourceInventory{Entries: []helmv2.ResourceRef{
				{ID: ns + "_" + name + "_apps_Deployment", Version: "v1"},
				{ID: ns + "_" + name + "__Service", Version: "v1"},
			}},
		},
	}
}

func kustom(ns, name, srcKind, srcName, path, rev string, conds []metav1.Condition, deps ...meta.DependencyReference) *kustomizev1.Kustomization {
	return &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Generation: 2},
		Spec: kustomizev1.KustomizationSpec{
			Interval:  metav1.Duration{Duration: 5 * time.Minute},
			Path:      path,
			Prune:     true,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: srcKind, Namespace: "flux-system", Name: srcName},
			DependsOn: deps,
		},
		Status: kustomizev1.KustomizationStatus{
			ObservedGeneration:  2,
			LastAppliedRevision: rev,
			Conditions:          conds,
			Inventory: &kustomizev1.ResourceInventory{Entries: []kustomizev1.ResourceRef{
				{ID: "apps_" + name + "_apps_Deployment", Version: "v1"},
				{ID: "apps_" + name + "__Service", Version: "v1"},
			}},
		},
	}
}

func unstr(gvk schema.GroupVersionKind, ns, name string, spec, status map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvk.GroupVersion().String(),
		"kind":       gvk.Kind,
		"metadata": map[string]any{
			"namespace":  ns,
			"name":       name,
			"generation": int64(1),
		},
		"spec":   spec,
		"status": status,
	}}
	return u
}

func sharedEcosystem(env string) []client.Object {
	nowStr := time.Now().Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	return []client.Object{
		unstr(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageRepository"},
			"flux-system", "payments-api",
			map[string]any{"image": "ghcr.io/jaredpricedev/payments-api", "interval": "5m", "provider": "generic"},
			map[string]any{
				"observedGeneration": int64(1),
				"lastScanResult":     map[string]any{"tagCount": int64(24), "scanTime": nowStr, "latestTags": []any{"1.5.0", "1.4.2", "1.4.0"}},
				"conditions":         []any{map[string]any{"type": "Ready", "status": "True", "reason": "Succeeded", "message": "scanned 24 tags", "lastTransitionTime": nowStr}},
			},
		),
		unstr(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImagePolicy"},
			"flux-system", "payments-api",
			map[string]any{"imageRepositoryRef": map[string]any{"name": "payments-api"}, "policy": map[string]any{"semver": map[string]any{"range": ">=1.0.0 <2.0.0"}}},
			map[string]any{
				"observedGeneration": int64(1),
				"latestRef":          map[string]any{"name": "ghcr.io/jaredpricedev/payments-api", "tag": "1.5.0", "digest": "sha256:aaaa11112222"},
				"conditions":         []any{map[string]any{"type": "Ready", "status": "True", "reason": "Succeeded", "message": "Latest image tag resolved to 1.5.0", "lastTransitionTime": nowStr}},
			},
		),
		unstr(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "Provider"},
			"flux-system", "slack-platform",
			map[string]any{"type": "slack", "channel": "#k8s-alerts-" + env, "secretRef": map[string]any{"name": "slack-webhook"}},
			map[string]any{},
		),
		unstr(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "Alert"},
			"flux-system", "flux-errors",
			map[string]any{"providerRef": map[string]any{"name": "slack-platform"}, "eventSeverity": "error", "summary": env + " cluster Flux errors", "eventSources": []any{map[string]any{"kind": "Kustomization", "name": "*"}, map[string]any{"kind": "HelmRelease", "name": "*"}}},
			map[string]any{},
		),
		unstr(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "FluxInstance"},
			"flux-system", "flux",
			map[string]any{"distribution": map[string]any{"version": "2.8.x", "registry": "ghcr.io/fluxcd"}, "sync": map[string]any{"kind": "OCIRepository", "url": "oci://ghcr.io/jaredpricedev/fleet-infra", "path": "./clusters/" + env}},
			map[string]any{
				"observedGeneration":  int64(1),
				"lastAppliedRevision": "2.8.1",
				"conditions":          []any{map[string]any{"type": "Ready", "status": "True", "reason": "ReconciliationSucceeded", "message": "Flux 2.8.1 healthy", "lastTransitionTime": nowStr}},
			},
		),
	}
}

func devFixtures() []client.Object {
	objs := []client.Object{
		ociRepo("flux-system", "payments-api", "oci://ghcr.io/jaredpricedev/charts/payments-api", "1.x", "1.5.0@sha256:a1b2c3d4e5f60708090a", readyCond("stored artifact for 1.5.0", 3*time.Minute)),
		ociRepo("flux-system", "checkout-ui", "oci://ghcr.io/jaredpricedev/charts/checkout-ui", "2.x", "2.1.0@sha256:11223344556677889900", readyCond("stored artifact for 2.1.0", 6*time.Minute)),
		ociRepo("flux-system", "platform-manifests", "oci://ghcr.io/jaredpricedev/manifests/platform", "6.x", "6.15.1@sha256:deadbeef1234567890ab", readyCond("stored artifact for 6.15.1", 4*time.Minute)),
		&sourcev1.GitRepository{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "fleet-infra", Generation: 1},
			Spec:       sourcev1.GitRepositorySpec{URL: "https://github.com/jaredpricedev/fleet-infra", Reference: &sourcev1.GitRepositoryRef{Branch: "main"}, Interval: metav1.Duration{Duration: time.Minute}},
			Status: sourcev1.GitRepositoryStatus{
				ObservedGeneration: 1,
				Conditions:         readyCond("stored artifact for main@7c4e91a", 2*time.Minute),
				Artifact:           &meta.Artifact{Revision: "main@sha1:7c4e91a2b3c4d5e6f7890123456789abcdef0123", LastUpdateTime: metav1.NewTime(time.Now().Add(-2 * time.Minute))},
			},
		},
		kustom("flux-system", "infra-core", "OCIRepository", "platform-manifests", "./infra", "6.15.1@sha256:deadbeef1234567890ab", readyCond("Applied revision: 6.15.1", 4*time.Minute)),
		kustom("flux-system", "platform-apps", "GitRepository", "fleet-infra", "./clusters/dev/apps", "main@sha1:7c4e91a", readyCond("Applied revision: main@7c4e91a", 2*time.Minute), meta.DependencyReference{Name: "infra-core"}),
		helmRel("apps", "payments-api", "payments-api", "payments-api", "1.5.0", "1.5.0", readyCond("Helm upgrade succeeded", 3*time.Minute), helmv2.Snapshots{
			{Version: 4, ChartName: "payments-api", ChartVersion: "1.5.0", AppVersion: "1.5.0", Status: "deployed", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-3 * time.Minute))},
			{Version: 3, ChartName: "payments-api", ChartVersion: "1.4.2", AppVersion: "1.4.2", Status: "superseded", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-2 * time.Hour))},
		}),
		helmRel("apps", "checkout-ui", "checkout-ui", "checkout-ui", "2.1.0", "2.1.0", readyCond("Helm upgrade succeeded", 6*time.Minute), helmv2.Snapshots{
			{Version: 2, ChartName: "checkout-ui", ChartVersion: "2.1.0", AppVersion: "2.1.0", Status: "deployed", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-6 * time.Minute))},
		}),
	}
	return append(objs, sharedEcosystem("dev")...)
}

func stagingFixtures() []client.Object {
	objs := []client.Object{
		ociRepo("flux-system", "payments-api", "oci://ghcr.io/jaredpricedev/charts/payments-api", "1.x", "1.4.2@sha256:99887766554433221100", readyCond("stored artifact for 1.4.2", 42*time.Minute)),
		ociRepo("flux-system", "checkout-ui", "oci://ghcr.io/jaredpricedev/charts/checkout-ui", "2.x", "2.0.3@sha256:554433221100ffeeddcc", readyCond("stored artifact for 2.0.3", 3*time.Hour)),
		ociRepo("flux-system", "platform-manifests", "oci://ghcr.io/jaredpricedev/manifests/platform", "6.x", "6.15.0@sha256:cafe1234567890abcdef", readyCond("stored artifact for 6.15.0", 2*time.Hour)),
		// Intentional multi-hop failure chain for showcasing 1-click root-cause diagnosis & blast-radius topology:
		ociRepo("flux-system", "billing-oci", "oci://ghcr.io/jaredpricedev/manifests/billing", "3.x", "", failCond("OCIArtifactFetchFailed", "failed to pull artifact: 401 unauthorized: ghcr pull secret expired", 90*time.Second)),
		kustom("flux-system", "infra-core", "OCIRepository", "platform-manifests", "./infra", "6.15.0@sha256:cafe1234567890abcdef", readyCond("Applied revision: 6.15.0", 2*time.Hour)),
		kustom("flux-system", "billing-infra", "OCIRepository", "billing-oci", "./infra", "", failCond("ArtifactFailed", "OCIRepository 'flux-system/billing-oci' is not ready", 85*time.Second)),
		kustom("flux-system", "billing-app", "OCIRepository", "billing-oci", "./app", "", failCond("DependencyNotReady", "dependency 'flux-system/billing-infra' is not ready", 80*time.Second), meta.DependencyReference{Name: "billing-infra"}),
		helmRel("apps", "payments-api", "payments-api", "payments-api", "1.4.2", "1.4.2", readyCond("Helm upgrade succeeded", 42*time.Minute), helmv2.Snapshots{
			{Version: 3, ChartName: "payments-api", ChartVersion: "1.4.2", AppVersion: "1.4.2", Status: "deployed", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-42 * time.Minute))},
			{Version: 2, ChartName: "payments-api", ChartVersion: "1.4.1", AppVersion: "1.4.1", Status: "superseded", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-24 * time.Hour))},
		}),
		helmRel("apps", "checkout-ui", "checkout-ui", "checkout-ui", "2.0.3", "2.0.3", readyCond("Helm upgrade succeeded", 3*time.Hour), helmv2.Snapshots{
			{Version: 5, ChartName: "checkout-ui", ChartVersion: "2.0.3", AppVersion: "2.0.3", Status: "deployed", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-3 * time.Hour))},
		}),
		&corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Namespace: "flux-system", Name: "billing-oci-err"},
			InvolvedObject: corev1.ObjectReference{Kind: "OCIRepository", Namespace: "flux-system", Name: "billing-oci"},
			Type:           corev1.EventTypeWarning, Reason: "OCIArtifactFetchFailed",
			Message: "GET https://ghcr.io/v2/jaredpricedev/manifests/billing/tags/list: UNAUTHORIZED (401)",
			Count:   4, LastTimestamp: metav1.NewTime(time.Now().Add(-45 * time.Second)),
		},
	}
	return append(objs, sharedEcosystem("staging")...)
}

func prodFixtures() []client.Object {
	objs := []client.Object{
		ociRepo("flux-system", "payments-api", "oci://ghcr.io/jaredpricedev/charts/payments-api", "1.x", "1.4.0@sha256:00112233445566778899", readyCond("stored artifact for 1.4.0", 26*time.Hour)),
		ociRepo("flux-system", "checkout-ui", "oci://ghcr.io/jaredpricedev/charts/checkout-ui", "2.x", "2.0.3@sha256:554433221100ffeeddcc", readyCond("stored artifact for 2.0.3", 14*time.Hour)),
		ociRepo("flux-system", "platform-manifests", "oci://ghcr.io/jaredpricedev/manifests/platform", "6.x", "6.14.2@sha256:babe9876543210fedcba", readyCond("stored artifact for 6.14.2", 48*time.Hour)),
		kustom("flux-system", "infra-core", "OCIRepository", "platform-manifests", "./infra", "6.14.2@sha256:babe9876543210fedcba", readyCond("Applied revision: 6.14.2", 48*time.Hour)),
		helmRel("apps", "payments-api", "payments-api", "payments-api", "1.4.0", "1.4.0", readyCond("Helm upgrade succeeded", 26*time.Hour), helmv2.Snapshots{
			{Version: 7, ChartName: "payments-api", ChartVersion: "1.4.0", AppVersion: "1.4.0", Status: "deployed", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-26 * time.Hour))},
			{Version: 6, ChartName: "payments-api", ChartVersion: "1.3.9", AppVersion: "1.3.9", Status: "superseded", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-72 * time.Hour))},
		}),
		helmRel("apps", "checkout-ui", "checkout-ui", "checkout-ui", "2.0.3", "2.0.3", readyCond("Helm upgrade succeeded", 14*time.Hour), helmv2.Snapshots{
			{Version: 4, ChartName: "checkout-ui", ChartVersion: "2.0.3", AppVersion: "2.0.3", Status: "deployed", Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-14 * time.Hour))},
		}),
	}
	return append(objs, sharedEcosystem("prod")...)
}

// AppliedBy marks demo objects ("cluster/namespace/name") as applied by a
// Flux Kustomization ("namespace/name"), as kustomize-controller labels
// them: promotions cannot patch them directly.
var AppliedBy = map[string]string{}

func markAppliedBy(clusterName string, objs []client.Object) {
	for _, o := range objs {
		ks, ok := AppliedBy[clusterName+"/"+o.GetNamespace()+"/"+o.GetName()]
		if !ok {
			continue
		}
		ns, name, _ := strings.Cut(ks, "/")
		l := o.GetLabels()
		if l == nil {
			l = map[string]string{}
		}
		l["kustomize.toolkit.fluxcd.io/name"], l["kustomize.toolkit.fluxcd.io/namespace"] = name, ns
		o.SetLabels(l)
	}
}

// BrokenVersions are the demo's bad releases: checkout-ui 2.1.0 works in
// dev but crash-loops in staging, so its automatic promotion there fails
// verification and is rolled back. Keys are "cluster/namespace/name" of the
// OCIRepository, values the broken tag.
var BrokenVersions = map[string]string{"staging/flux-system/checkout-ui": "2.1.0"}

// simulateControllers plays source-controller and helm-controller for the
// demo fleet: an OCIRepository moved to a new tag stores that tag's artifact,
// and the HelmReleases charting from it upgrade to it. Without it, demo
// promotions would never show up in the matrix.
func simulateControllers(ctx context.Context, c client.Client, clusterName string, ref store.ObjectRef, digests map[string]string) {
	if ref.Kind != sourcev1.OCIRepositoryKind {
		return
	}
	oci := &sourcev1.OCIRepository{}
	if c.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, oci) != nil ||
		oci.Spec.Reference == nil || oci.Spec.Reference.Tag == "" || oci.Status.Artifact == nil {
		return
	}
	tag := oci.Spec.Reference.Tag
	digest, known := digests[oci.Spec.URL+":"+tag]
	if d := oci.Spec.Reference.Digest; d != "" {
		// source-controller pulls a pinned digest whatever the tag holds.
		digest, known = d, true
	}
	if !known {
		sum := sha256.Sum256([]byte(oci.Spec.URL + ":" + tag))
		digest = "sha256:" + hex.EncodeToString(sum[:])
	}
	now := metav1.Now()
	oci.Status.Artifact.Revision = tag + "@" + digest
	if oci.Spec.Reference.Digest != "" {
		oci.Status.Artifact.Revision = digest // as source-controller reports a pinned digest
	}
	oci.Status.Artifact.Digest = digest
	oci.Status.Artifact.LastUpdateTime = now
	oci.Status.Conditions = readyCond("stored artifact for digest '"+tag+"@"+digest[:min(15, len(digest))]+"'", 0)
	if c.Update(ctx, oci) != nil {
		return
	}

	// kustomize-controller applies the new revision.
	var kss kustomizev1.KustomizationList
	if c.List(ctx, &kss) == nil {
		for i := range kss.Items {
			ks := &kss.Items[i]
			r := ks.Spec.SourceRef
			if r.Kind != sourcev1.OCIRepositoryKind || r.Name != oci.Name || cmp.Or(r.Namespace, ks.Namespace) != oci.Namespace || ks.Spec.Suspend {
				continue
			}
			ks.Status.LastAppliedRevision = oci.Status.Artifact.Revision
			ks.Status.LastAttemptedRevision = oci.Status.Artifact.Revision
			ks.Status.Conditions = readyCond("Applied revision: "+oci.Status.Artifact.Revision, 0)
			_ = c.Update(ctx, ks)
		}
	}

	chartVersion := strings.ReplaceAll(tag, "_", "+")
	broken := BrokenVersions[clusterName+"/"+oci.Namespace+"/"+oci.Name] == tag
	var hrs helmv2.HelmReleaseList
	if c.List(ctx, &hrs) != nil {
		return
	}
	for i := range hrs.Items {
		hr := &hrs.Items[i]
		r := hr.Spec.ChartRef
		if r == nil || r.Kind != sourcev1.OCIRepositoryKind || r.Name != oci.Name || cmp.Or(r.Namespace, hr.Namespace) != oci.Namespace || hr.Spec.Suspend {
			continue
		}
		next := int(1)
		for j := range hr.Status.History {
			hr.Status.History[j].Status = "superseded"
			next = max(next, hr.Status.History[j].Version+1)
		}
		status := "deployed"
		if broken {
			status = "failed"
		}
		hr.Status.History = append(helmv2.Snapshots{{
			Version: next, Name: hr.Name, Namespace: hr.Namespace, ChartName: hr.Name, ChartVersion: chartVersion,
			AppVersion: chartVersion, Status: status, Action: "upgrade", LastDeployed: now,
		}}, hr.Status.History...)
		hr.Status.LastAttemptedRevision = chartVersion
		hr.Status.Conditions = readyCond("Helm upgrade succeeded for release "+hr.Namespace+"/"+hr.Name+" with chart "+chartVersion, 0)
		if broken {
			hr.Status.Conditions = failCond("UpgradeFailed", "Helm upgrade failed for release "+hr.Namespace+"/"+hr.Name+" with chart "+
				chartVersion+": context deadline exceeded; Deployment/"+hr.Name+": pod "+hr.Name+"-7d9f8c6b5-x2kqp is in CrashLoopBackOff "+
				"(back-off 40s restarting failed container): panic: missing required env CHECKOUT_PAYMENTS_URL", 0)
		}
		_ = c.Update(ctx, hr)
	}
}

// demoValues are the spec.values of the payments-api HelmRelease per
// cluster: environments drift in more than their versions, which the
// environment comparison view shows.
var demoValues = map[string]string{
	"dev":     `{"replicaCount":1,"featureFlags":{"newCheckout":true},"resources":{"limits":{"memory":"512Mi"}}}`,
	"staging": `{"replicaCount":2,"featureFlags":{"newCheckout":true},"resources":{"limits":{"memory":"512Mi"}}}`,
	"prod":    `{"replicaCount":4,"featureFlags":{"newCheckout":false},"resources":{"limits":{"memory":"256Mi"}},"podDisruptionBudget":{"minAvailable":3}}`,
}

func setDemoValues(clusterName string, objs []client.Object) {
	v, ok := demoValues[clusterName]
	if !ok {
		return
	}
	for _, o := range objs {
		if hr, ok := o.(*helmv2.HelmRelease); ok && hr.Namespace == "apps" && hr.Name == "payments-api" {
			hr.Spec.Values = &apiextensionsv1.JSON{Raw: []byte(v)}
		}
	}
}
