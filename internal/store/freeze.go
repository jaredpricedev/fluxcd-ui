package store

import (
	"context"
	"encoding/json"
	"fmt"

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
