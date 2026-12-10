package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

var (
	// ErrSuspended is returned when reconciling a suspended object, which
	// its controller would ignore.
	ErrSuspended = errors.New("object is suspended: resume it first")
	// ErrNotReconciled is returned when reconciling an object that Flux never
	// reconciles, such as an OCI HelmRepository.
	ErrNotReconciled = errors.New("object is not reconciled by Flux")
)

// ObjectRef identifies a Flux object.
type ObjectRef struct {
	Kind      string
	Namespace string
	Name      string
	// Implied marks a HelmRelease's HelmChart in a reconcile plan: it is
	// reconciled as part of the HelmRelease, and authorized through it.
	Implied bool
}

func (r ObjectRef) String() string {
	return r.Kind + " " + r.Namespace + "/" + r.Name
}

// GroupResource returns the API group and resource of the object's kind, as
// used in RBAC rules.
func (r ObjectRef) GroupResource() schema.GroupResource {
	return kindResources[r.Kind]
}

// sourceKinds are the kinds source-controller reconciles on request.
var sourceKinds = map[string]bool{
	sourcev1.GitRepositoryKind:  true,
	sourcev1.OCIRepositoryKind:  true,
	sourcev1.BucketKind:         true,
	sourcev1.HelmRepositoryKind: true,
	sourcev1.HelmChartKind:      true,
}

// SetSuspended suspends or resumes an object, like `flux suspend` and
// `flux resume`. Resuming changes the spec, which makes the controller
// reconcile right away. An explicit suspend or resume takes the object out of
// any cluster freeze, so that unfreezing leaves the operator's choice alone.
func (s *Store) SetSuspended(ctx context.Context, k flux.Kind, namespace, name string, suspend bool) error {
	patch := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:null}},"spec":{"suspend":%t}}`, FreezeAnnotation, suspend)
	return s.patch(ctx, ObjectRef{Kind: k.GVK.Kind, Namespace: namespace, Name: name}, patch)
}

// ReconcilePlan returns the objects a reconcile request annotates: sources
// first, the object itself last. As the flux CLI does, a HelmRelease's
// HelmChart is always included. With withSource, the object's sources are
// included too, recursively.
func (s *Store) ReconcilePlan(ctx context.Context, k flux.Kind, namespace, name string, withSource bool) ([]ObjectRef, error) {
	obj := k.NewObject()
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return nil, err
	}
	switch k.Describe(obj).Status.State {
	case flux.StateSuspended:
		return nil, ErrSuspended
	case flux.StateStatic:
		return nil, ErrNotReconciled
	default: // every other state can be reconciled
	}

	refs, err := s.sources(ctx, obj, withSource)
	if err != nil {
		return nil, err
	}
	return append(refs, ObjectRef{Kind: k.GVK.Kind, Namespace: namespace, Name: name}), nil
}

// RequestReconcile requests a reconciliation of each object in order, like
// `flux reconcile`: it sets the reconcile.fluxcd.io/requestedAt annotation.
func (s *Store) RequestReconcile(ctx context.Context, refs []ObjectRef) error {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{meta.ReconcileRequestAnnotation: time.Now().Format(time.RFC3339Nano)},
		},
	})
	if err != nil {
		return err
	}
	for _, ref := range refs {
		if err := s.patch(ctx, ref, patch); err != nil {
			return fmt.Errorf("requesting reconciliation of %s: %w", ref, err)
		}
	}
	return nil
}

// sources returns the objects to reconcile before obj, deepest source first.
func (s *Store) sources(ctx context.Context, obj client.Object, withSource bool) ([]ObjectRef, error) {
	switch o := obj.(type) {
	case *kustomizev1.Kustomization:
		if !withSource {
			return nil, nil
		}
		ref := o.Spec.SourceRef
		return sourceRefs(ObjectRef{Kind: ref.Kind, Namespace: cmp.Or(ref.Namespace, o.Namespace), Name: ref.Name}), nil

	case *sourcev1.HelmChart:
		if !withSource {
			return nil, nil
		}
		ref := o.Spec.SourceRef
		return sourceRefs(ObjectRef{Kind: ref.Kind, Namespace: o.Namespace, Name: ref.Name}), nil

	case *helmv2.HelmRelease:
		chart, ok := helmReleaseChart(o)
		chart.Implied = chart.Kind == sourcev1.HelmChartKind
		switch {
		case !ok:
			return nil, nil
		case chart.Kind != sourcev1.HelmChartKind: // an OCIRepository chartRef
			if !withSource {
				return nil, nil
			}
			return sourceRefs(chart), nil
		case !withSource:
			return []ObjectRef{chart}, nil
		}
		hc := &sourcev1.HelmChart{}
		if err := s.reader.Get(ctx, client.ObjectKey{Namespace: chart.Namespace, Name: chart.Name}, hc); err != nil {
			return nil, fmt.Errorf("getting %s: %w", chart, err)
		}
		return append(sourceRefs(ObjectRef{Kind: hc.Spec.SourceRef.Kind, Namespace: hc.Namespace, Name: hc.Spec.SourceRef.Name}), chart), nil
	}
	return nil, nil
}

// helmReleaseChart returns the HelmChart or OCIRepository a HelmRelease
// installs its chart from.
func helmReleaseChart(hr *helmv2.HelmRelease) (ObjectRef, bool) {
	if r := hr.Spec.ChartRef; r != nil {
		return ObjectRef{Kind: r.Kind, Namespace: cmp.Or(r.Namespace, hr.Namespace), Name: r.Name}, true
	}
	if hr.Spec.Chart == nil {
		return ObjectRef{}, false
	}
	// helm-controller records the HelmChart it manages as "namespace/name".
	if ns, name, ok := strings.Cut(hr.Status.HelmChart, "/"); ok {
		return ObjectRef{Kind: sourcev1.HelmChartKind, Namespace: ns, Name: name}, true
	}
	ns := cmp.Or(hr.Spec.Chart.Spec.SourceRef.Namespace, hr.Namespace)
	return ObjectRef{Kind: sourcev1.HelmChartKind, Namespace: ns, Name: hr.Namespace + "-" + hr.Name}, true
}

// sourceRefs keeps ref only if it is a kind source-controller reconciles.
func sourceRefs(ref ObjectRef) []ObjectRef {
	if sourceKinds[ref.Kind] {
		return []ObjectRef{ref}
	}
	return nil
}

// ForceReconcile sets both reconcile.fluxcd.io/requestedAt and
// reconcile.fluxcd.io/forceAt (equivalent to `flux reconcile --force`).
func (s *Store) ForceReconcile(ctx context.Context, k flux.Kind, namespace, name string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{
				meta.ReconcileRequestAnnotation: now,
				"reconcile.fluxcd.io/forceAt":   now,
			},
		},
	})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: k.GVK.Kind, Namespace: namespace, Name: name}, patch)
}

// ResetHelmRelease sets reconcile.fluxcd.io/resetAt and requestedAt (equivalent
// to `flux reconcile helmrelease --reset`) to rescue a HelmRelease whose
// remediation retries are exhausted.
func (s *Store) ResetHelmRelease(ctx context.Context, namespace, name string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{
				meta.ReconcileRequestAnnotation: now,
				"reconcile.fluxcd.io/resetAt":   now,
			},
		},
	})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: helmv2.HelmReleaseKind, Namespace: namespace, Name: name}, patch)
}

// PatchOCIRef updates an OCIRepository's spec.ref (tag, semver, or digest)
// and triggers an immediate reconciliation.
func (s *Store) PatchOCIRef(ctx context.Context, namespace, name, tag, semverExpr, digest string) error {
	ref := map[string]any{
		"tag":    nil,
		"semver": nil,
		"digest": nil,
	}
	if tag != "" {
		ref["tag"] = tag
	}
	if semverExpr != "" {
		ref["semver"] = semverExpr
	}
	if digest != "" {
		ref["digest"] = digest
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{meta.ReconcileRequestAnnotation: now},
		},
		"spec": map[string]any{
			"ref": ref,
		},
	})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: sourcev1.OCIRepositoryKind, Namespace: namespace, Name: name}, patch)
}

// PinOCIDigest sets an OCIRepository's spec.ref.digest, which
// source-controller fetches in place of its tag, or removes it when digest
// is "". The tag stays, so removing the pin follows the tag again. The
// field is not one a Kustomization applying the object sets, so its next
// apply leaves the pin alone.
func (s *Store) PinOCIDigest(ctx context.Context, namespace, name, digest string) error {
	var d any
	if digest != "" {
		d = digest
	}
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"ref": map[string]any{"digest": d}}})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: sourcev1.OCIRepositoryKind, Namespace: namespace, Name: name}, patch)
}

// PatchHelmReleaseChartVersion updates a HelmRelease's spec.chart.spec.version
// and triggers an immediate reconciliation.
func (s *Store) PatchHelmReleaseChartVersion(ctx context.Context, namespace, name, version string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{meta.ReconcileRequestAnnotation: now},
		},
		"spec": map[string]any{
			"chart": map[string]any{
				"spec": map[string]any{
					"version": version,
				},
			},
		},
	})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: helmv2.HelmReleaseKind, Namespace: namespace, Name: name}, patch)
}

// patch applies a JSON merge patch to a Flux object.
func (s *Store) patch(ctx context.Context, ref ObjectRef, patch []byte) error {
	gvk, ok := kindGVKs[ref.Kind]
	if !ok {
		return fmt.Errorf("unsupported kind %q", ref.Kind)
	}
	if k, found := flux.KindByGroupKind(gvk.Group, gvk.Kind); found {
		if discovered := s.State(k.ID).GVK; discovered.Version != "" {
			gvk = discovered
		}
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	obj.SetNamespace(ref.Namespace)
	obj.SetName(ref.Name)
	if err := s.writer.Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch)); err != nil {
		return err
	}
	if s.afterPatch != nil {
		s.afterPatch(ctx, s.writer, ref)
	}
	return nil
}

var kindGVKs = func() map[string]schema.GroupVersionKind {
	m := map[string]schema.GroupVersionKind{}
	for _, k := range flux.Kinds {
		m[k.GVK.Kind] = k.GVK
	}
	return m
}()

var kindResources = func() map[string]schema.GroupResource {
	m := map[string]schema.GroupResource{
		"Deployment":  {Group: "apps", Resource: "deployments"},
		"StatefulSet": {Group: "apps", Resource: "statefulsets"},
		"DaemonSet":   {Group: "apps", Resource: "daemonsets"},
	}
	for _, k := range flux.Kinds {
		m[k.GVK.Kind] = schema.GroupResource{Group: k.GVK.Group, Resource: k.ID}
	}
	return m
}()

// HelmReleaseChartRef returns the OCIRepository a HelmRelease installs its
// chart from through spec.chartRef, if it does.
func (s *Store) HelmReleaseChartRef(ctx context.Context, namespace, name string) (ObjectRef, bool) {
	hr := &helmv2.HelmRelease{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, hr); err != nil {
		return ObjectRef{}, false
	}
	if r := hr.Spec.ChartRef; r != nil && r.Kind == sourcev1.OCIRepositoryKind {
		return ObjectRef{Kind: r.Kind, Namespace: cmp.Or(r.Namespace, hr.Namespace), Name: r.Name}, true
	}
	return ObjectRef{}, false
}

// ChartSourceDigest returns the manifest digest of the artifact the
// OCIRepository a HelmRelease's spec.chartRef names holds now, or "".
func (s *Store) ChartSourceDigest(ctx context.Context, namespace, name string) string {
	src, ok := s.HelmReleaseChartRef(ctx, namespace, name)
	if !ok {
		return ""
	}
	repo := &sourcev1.OCIRepository{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: src.Namespace, Name: src.Name}, repo); err != nil || repo.Status.Artifact == nil {
		return ""
	}
	// The OCI manifest digest is in the revision ("<tag>@sha256:..."):
	// status.artifact.digest is the digest of source-controller's tarball.
	_, digest := SplitVersion(flux.OCIRevision(repo))
	return digest
}

// PromoteHelmReleaseChart moves a HelmRelease to chart version: through the
// OCIRepository its spec.chartRef names, whose tag it sets, or else through
// spec.chart.spec.version. It returns the object it patched.
func (s *Store) PromoteHelmReleaseChart(ctx context.Context, namespace, name, version, digest string) (ObjectRef, error) {
	hr := &helmv2.HelmRelease{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, hr); err != nil {
		return ObjectRef{}, err
	}
	self := ObjectRef{Kind: helmv2.HelmReleaseKind, Namespace: namespace, Name: name}
	switch {
	case hr.Spec.ChartRef != nil:
		src, ok := s.HelmReleaseChartRef(ctx, namespace, name)
		if !ok {
			return ObjectRef{}, fmt.Errorf("HelmRelease %s/%s takes its chart from a %s: promote that source instead", namespace, name, hr.Spec.ChartRef.Kind)
		}
		if err := s.PatchOCIRef(ctx, src.Namespace, src.Name, OCIChartTag(version), "", digest); err != nil {
			return ObjectRef{}, err
		}
		// The release picks the new chart up once the source has it; asking
		// now saves waiting for its interval.
		_ = s.RequestReconcile(ctx, []ObjectRef{self})
		return src, nil
	case hr.Spec.Chart != nil:
		return self, s.PatchHelmReleaseChartVersion(ctx, namespace, name, version)
	default:
		return ObjectRef{}, fmt.Errorf("HelmRelease %s/%s names no chart", namespace, name)
	}
}

// OCIChartTag returns the OCI tag Helm pushes a chart version under: OCI tags
// cannot hold "+", so Helm writes SemVer build metadata with "_".
func OCIChartTag(version string) string {
	return strings.ReplaceAll(StripChartDigest(version), "+", "_")
}

// StripChartDigest removes the "+<digest>" helm-controller appends to the
// version of a chart it takes from an OCIRepository (chartRef) whose tag
// has no build metadata: "6.7.1+4d5bd3562f0b" is the chart tagged "6.7.1"
// with digest sha256:4d5bd3562f0b...
func StripChartDigest(version string) string {
	base, meta, ok := strings.Cut(version, "+")
	if !ok || len(meta) != 12 {
		return version
	}
	for _, c := range meta {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return version
		}
	}
	return base
}
