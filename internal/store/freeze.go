package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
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
		if err := s.reader.List(ctx, list); err != nil {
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

// Annotations with which an object tells kustomize-controller to leave
// changes made in the cluster alone.
const (
	ksReconcileAnnotation = "kustomize.toolkit.fluxcd.io/reconcile" // "disabled"
	ksSSAAnnotation       = "kustomize.toolkit.fluxcd.io/ssa"       // "Ignore", "IfNotPresent"
)

// DirectPatchOwner reports whether patching an object directly in the
// cluster would be undone: it names the Kustomization that applies the
// object a promotion patches (for a HelmRelease taking its chart from an
// OCIRepository, that OCIRepository) and reports blocked when that
// Kustomization exists and would reapply the object. kustomize-controller
// leaves objects annotated kustomize.toolkit.fluxcd.io/reconcile: disabled,
// or ssa: Ignore or IfNotPresent, as they are in the cluster.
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
	ksName, ksNS := l["kustomize.toolkit.fluxcd.io/name"], l["kustomize.toolkit.fluxcd.io/namespace"]
	if ksName == "" {
		return target, "", false
	}
	owner = ksNS + "/" + ksName
	a := obj.GetAnnotations()
	if strings.EqualFold(a[ksReconcileAnnotation], "disabled") {
		return target, owner, false
	}
	switch strings.ToLower(a[ksSSAAnnotation]) {
	case "ignore", "ifnotpresent":
		return target, owner, false
	}
	// Labels left behind by a Kustomization that no longer exists.
	ks := &kustomizev1.Kustomization{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: ksNS, Name: ksName}, ks); apierrors.IsNotFound(err) {
		return target, owner, false
	}
	return target, owner, true
}

// GitOpsOwner returns the Flux Kustomization ("namespace/name") that applies
// an object, read from the labels kustomize-controller sets on what it
// applies. Changes patched directly into such an object are reverted at the
// Kustomization's next reconciliation.
func (s *Store) GitOpsOwner(ctx context.Context, k flux.Kind, namespace, name string) (string, bool) {
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return "", false
	}
	l := obj.GetLabels()
	ksName, ksNS := l["kustomize.toolkit.fluxcd.io/name"], l["kustomize.toolkit.fluxcd.io/namespace"]
	if ksName == "" {
		return "", false
	}
	return ksNS + "/" + ksName, true
}
