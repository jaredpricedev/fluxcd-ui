package store

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// FreezeAnnotation marks an object suspended by a cluster freeze. Its value is
// the JSON-encoded FreezeMeta of that freeze, so the freeze survives restarts
// of fluxcd-ui: the cluster itself is the source of truth.
const FreezeAnnotation = "fluxcd-ui.jaredpricedev.io/freeze"

// FreezeKinds are the kinds a cluster freeze suspends.
var FreezeKinds = []string{"kustomizations", "helmreleases"}

// FrozenObject is an object suspended by a freeze, with the freeze's metadata.
type FrozenObject struct {
	KindID    string
	Namespace string
	Name      string
	Meta      string // raw FreezeAnnotation value
}

// SetFrozen suspends (meta != "") or resumes (meta == "") an object and sets
// or removes the freeze annotation in the same patch.
func (s *Store) SetFrozen(ctx context.Context, k flux.Kind, namespace, name, meta string) error {
	var ann any // nil removes the annotation in a merge patch
	if meta != "" {
		ann = meta
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{FreezeAnnotation: ann}},
		"spec":     map[string]any{"suspend": meta != ""},
	})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: k.GVK.Kind, Namespace: namespace, Name: name}, patch)
}

// FrozenObjects lists the objects carrying the freeze annotation. ok is false
// while a freezable kind has not synced, as the answer would be incomplete.
func (s *Store) FrozenObjects(ctx context.Context) (objs []FrozenObject, ok bool, err error) {
	for _, id := range FreezeKinds {
		k, found := flux.KindByID(id)
		if !found {
			continue
		}
		st := s.State(id)
		if !st.Installed {
			continue
		}
		if !st.Synced {
			return nil, false, nil
		}
		list := k.NewListFor(st.GVK)
		// Only annotations are read: the informer cache may hand out its own
		// objects rather than a copy of each (this runs on every page).
		if err := s.reader.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
			return nil, false, fmt.Errorf("listing %s: %w", id, err)
		}
		items, err := apimeta.ExtractList(list)
		if err != nil {
			return nil, false, err
		}
		for _, item := range items {
			o, err := apimeta.Accessor(item)
			if err != nil {
				continue
			}
			if v, has := o.GetAnnotations()[FreezeAnnotation]; has {
				objs = append(objs, FrozenObject{KindID: id, Namespace: o.GetNamespace(), Name: o.GetName(), Meta: v})
			}
		}
	}
	return objs, true, nil
}

// Annotations with which an object tells kustomize-controller or Flux Operator
// to leave changes made in the cluster alone.
const (
	ksReconcileAnnotation = "kustomize.toolkit.fluxcd.io/reconcile" // "disabled"
	ksSSAAnnotation       = "kustomize.toolkit.fluxcd.io/ssa"       // "Ignore", "IfNotPresent"
	foReconcileAnnotation = "fluxcd.controlplane.io/reconcile"      // "disabled"
)

// GateHoldAnnotation marks an OCIRepository managed by a freeze-gate pipeline
// stage. Separate from FreezeAnnotation so cluster freezes and gate holds never
// interfere with each other.
const GateHoldAnnotation = flux.GateHoldAnnotation

// Gate hold state machine values stored in GateHoldAnnotation.
const (
	GateStateHeld      = "held"
	GateStateReleasing = "releasing"
)

// GateHoldState is the durable state stored as JSON in GateHoldAnnotation on a
// gate-managed OCIRepository so restarts or leader handovers never leave an
// object permanently un-held.
type GateHoldState struct {
	State          string    `json:"state"`
	Pipeline       string    `json:"pipeline,omitempty"`
	SourceCluster  string    `json:"sourceCluster,omitempty"`
	SourceObject   string    `json:"sourceObject,omitempty"`
	PreviousDigest string    `json:"previousDigest,omitempty"`
	TargetDigest   string    `json:"targetDigest,omitempty"`
	BackupDigest   string    `json:"backupDigest,omitempty"`
	BackupRevision string    `json:"backupRevision,omitempty"`
	StartedAt      time.Time `json:"startedAt,omitzero"`
	Deadline       time.Time `json:"deadline,omitzero"`
	By             string    `json:"by,omitempty"`
	// ReleasePin: the release pinned spec.ref.digest to TargetDigest, so
	// re-holding removes the pin. A rollback's pin, which stays until the
	// next release, is not one.
	ReleasePin bool `json:"releasePin,omitempty"`
}

// OCIRepoInfo is a snapshot of an OCIRepository used by freeze-gate pipelines.
type OCIRepoInfo struct {
	ResourceVersion string
	Namespace       string
	Name            string
	URL             string
	Tag             string
	Suspended       bool
	Version         string
	Digest          string
	LastUpdateTime  time.Time
	RevisionMeta    string // org.opencontainers.image.revision when present
	CreatedMeta     string // org.opencontainers.image.created when present
	GateHold        *GateHoldState
	Annotations     map[string]string
	Labels          map[string]string
	SuspendOwner    string // non-empty if a controller's managedFields owns spec.suspend
	// PinnedDigest is spec.ref.digest: a freeze-gate rollback pins the
	// build that ran before a failed one, as its tag names the failed one,
	// and a release pins the build it fetches until it holds again.
	PinnedDigest string
}

// ParseGateHold decodes GateHoldAnnotation from annotations, returning nil if
// absent or invalid.
func ParseGateHold(annotations map[string]string) *GateHoldState {
	raw := strings.TrimSpace(annotations[GateHoldAnnotation])
	if raw == "" {
		return nil
	}
	var st GateHoldState
	if json.Unmarshal([]byte(raw), &st) != nil || st.State == "" {
		return nil
	}
	return &st
}

// SetGateHold atomically updates an OCIRepository's GateHoldAnnotation and
// spec.suspend in a single merge patch. Passing st == nil removes the
// annotation.
func (s *Store) SetGateHold(ctx context.Context, namespace, name string, st *GateHoldState, suspend bool) error {
	return s.setGateHold(ctx, namespace, name, "", st, map[string]any{"suspend": suspend})
}

// SetGateHoldPinned is SetGateHold that also sets spec.ref.digest (see
// PinOCIDigest; "" removes the pin) in the same patch: a release fetches
// the pinned build from the moment the source resumes, and a re-hold
// follows the tag again from the moment it suspends.
func (s *Store) SetGateHoldPinned(ctx context.Context, info OCIRepoInfo, st *GateHoldState, suspend bool, digest string) error {
	var d any
	if digest != "" {
		d = digest
	}
	return s.setGateHold(ctx, info.Namespace, info.Name, info.ResourceVersion, st, map[string]any{"suspend": suspend, "ref": map[string]any{"digest": d}})
}

func (s *Store) setGateHold(ctx context.Context, namespace, name, version string, st *GateHoldState, spec map[string]any) error {
	var ann any
	if st != nil {
		raw, err := json.Marshal(st)
		if err != nil {
			return err
		}
		ann = string(raw)
	}
	metadata := map[string]any{"annotations": map[string]any{GateHoldAnnotation: ann}}
	// A stale leader or a second approver must not replace a newer gate transition.
	if version != "" {
		metadata["resourceVersion"] = version
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": metadata,
		"spec":     spec,
	})
	if err != nil {
		return err
	}
	return s.patch(ctx, ObjectRef{Kind: sourcev1.OCIRepositoryKind, Namespace: namespace, Name: name}, patch)
}

// OCIRepo returns freeze-gate metadata for one OCIRepository.
func (s *Store) OCIRepo(ctx context.Context, namespace, name string) (OCIRepoInfo, error) {
	oci := &sourcev1.OCIRepository{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, oci); err != nil {
		return OCIRepoInfo{}, err
	}
	return ociRepoInfo(oci), nil
}

// ListOCIRepos returns freeze-gate metadata for all synced OCIRepositories.
func (s *Store) ListOCIRepos(ctx context.Context) ([]OCIRepoInfo, error) {
	if st := s.State("ocirepositories"); !st.Installed || !st.Synced {
		return nil, nil
	}
	var list sourcev1.OCIRepositoryList
	if err := s.reader.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make([]OCIRepoInfo, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, ociRepoInfo(&list.Items[i]))
	}
	return out, nil
}

func ociRepoInfo(oci *sourcev1.OCIRepository) OCIRepoInfo {
	info := OCIRepoInfo{
		ResourceVersion: oci.ResourceVersion,
		Namespace:       oci.Namespace,
		Name:            oci.Name,
		URL:             oci.Spec.URL,
		Suspended:       oci.Spec.Suspend,
		GateHold:        ParseGateHold(oci.Annotations),
		Annotations:     oci.Annotations,
		Labels:          oci.Labels,
		SuspendOwner:    suspendFieldOwner(oci.ManagedFields),
	}
	if oci.Spec.Reference != nil {
		info.Tag = oci.Spec.Reference.Tag
		info.PinnedDigest = oci.Spec.Reference.Digest
	}
	info.Version, info.Digest = SplitVersion(flux.OCIRevision(oci))
	if oci.Status.Artifact != nil {
		info.LastUpdateTime = oci.Status.Artifact.LastUpdateTime.Time
		if md := oci.Status.Artifact.Metadata; md != nil {
			info.RevisionMeta = strings.TrimSpace(md["org.opencontainers.image.revision"])
			info.CreatedMeta = strings.TrimSpace(md["org.opencontainers.image.created"])
		}
	}
	return info
}

// suspendFieldOwner reports the manager name if a GitOps controller
// (kustomize-controller or flux-operator) owns spec.suspend in managedFields,
// meaning Server-Side Apply will overwrite spec.suspend: true on its next sync.
func suspendFieldOwner(entries []metav1.ManagedFieldsEntry) string {
	for _, e := range entries {
		mgr := strings.ToLower(e.Manager)
		if !strings.Contains(mgr, "kustomize-controller") && !strings.Contains(mgr, "flux-operator") {
			continue
		}
		if e.FieldsV1 == nil || len(e.FieldsV1.Raw) == 0 {
			continue
		}
		var root map[string]any
		if json.Unmarshal(e.FieldsV1.Raw, &root) != nil {
			continue
		}
		spec, _ := root["f:spec"].(map[string]any)
		if _, owns := spec["f:suspend"]; owns {
			return e.Manager
		}
	}
	return ""
}

// DirectPatchOwner reports whether patching an object directly in the
// cluster would be undone: it names the Flux Kustomization or Flux Operator
// ResourceSet/FluxInstance that applies the object a promotion patches (for a
// HelmRelease taking its chart from an OCIRepository, that OCIRepository) and
// reports blocked when that controller would reapply the object.
func (s *Store) DirectPatchOwner(ctx context.Context, kindID, namespace, name string) (target ObjectRef, owner string, blocked bool) {
	k, ok := flux.KindByID(kindID)
	if !ok {
		return ObjectRef{}, "", false
	}
	target = ObjectRef{Kind: k.GVK.Kind, Namespace: namespace, Name: name}
	if kindID == "helmreleases" {
		if src, ok := s.HelmReleaseChartRef(ctx, namespace, name); ok {
			target = src
			k, _ = flux.KindByID("ocirepositories")
		}
	}
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: target.Namespace, Name: target.Name}, obj); err != nil {
		return target, "", false
	}
	l := obj.GetLabels()
	a := obj.GetAnnotations()
	if strings.EqualFold(a[ksReconcileAnnotation], "disabled") || strings.EqualFold(a[foReconcileAnnotation], "disabled") {
		if owner, has := gitOpsOwnerFromLabels(l, target.Namespace); has {
			return target, owner, false
		}
		return target, "", false
	}
	switch strings.ToLower(a[ksSSAAnnotation]) {
	case "ignore", "ifnotpresent":
		if owner, has := gitOpsOwnerFromLabels(l, target.Namespace); has {
			return target, owner, false
		}
		return target, "", false
	}
	if ksName := l["kustomize.toolkit.fluxcd.io/name"]; ksName != "" {
		ksNS := cmp.Or(l["kustomize.toolkit.fluxcd.io/namespace"], target.Namespace)
		owner = ksNS + "/" + ksName
		// Labels left behind by a Kustomization that no longer exists.
		ks := &kustomizev1.Kustomization{}
		if err := s.reader.Get(ctx, client.ObjectKey{Namespace: ksNS, Name: ksName}, ks); apierrors.IsNotFound(err) {
			return target, owner, false
		}
		return target, owner, true
	}
	if owner, has := fluxOperatorOwnerFromLabels(l, target.Namespace); has {
		return target, owner, true
	}
	return target, "", false
}

// GitOpsOwner returns the Flux Kustomization ("namespace/name") or Flux
// Operator owner ("flux-operator:namespace/name") that applies an object, read
// from the labels kustomize-controller or flux-operator sets on what it
// applies.
func (s *Store) GitOpsOwner(ctx context.Context, k flux.Kind, namespace, name string) (string, bool) {
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return "", false
	}
	return gitOpsOwnerFromLabels(obj.GetLabels(), namespace)
}

func gitOpsOwnerFromLabels(l map[string]string, fallbackNS string) (string, bool) {
	if ksName := l["kustomize.toolkit.fluxcd.io/name"]; ksName != "" {
		return cmp.Or(l["kustomize.toolkit.fluxcd.io/namespace"], fallbackNS) + "/" + ksName, true
	}
	return fluxOperatorOwnerFromLabels(l, fallbackNS)
}

func fluxOperatorOwnerFromLabels(l map[string]string, fallbackNS string) (string, bool) {
	if name := l["fluxcd.controlplane.io/name"]; name != "" {
		ns := cmp.Or(l["fluxcd.controlplane.io/namespace"], fallbackNS)
		return "flux-operator:" + ns + "/" + name, true
	}
	if name := l["resourceset.fluxcd.controlplane.io/name"]; name != "" {
		ns := cmp.Or(l["resourceset.fluxcd.controlplane.io/namespace"], fallbackNS)
		return "flux-operator:" + ns + "/" + name, true
	}
	return "", false
}
