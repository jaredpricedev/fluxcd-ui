// Package flux maps Flux custom resources to the view models rendered by the UI.
package flux

import (
	"fmt"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Cell is a kind-specific table cell.
type Cell struct {
	Text string
	Mono bool
	// Source, on a cell naming the source the object reconciles from, holds
	// that source's state.
	Source *SourceStatus
}

// Field is a labeled value shown in the detail drawer.
type Field struct {
	Label string
	Value string
	Mono  bool
	// Time, when set, is rendered as a relative time instead of Value.
	Time time.Time
}

// Row is one object in a section table.
type Row struct {
	Kind      string // Kind.ID
	Namespace string
	Name      string
	Cells     []Cell // one per Kind.Columns
	Revision  string // full revision; shortened at render time
	// Label is a readable name of a source's artifact, from the annotations
	// it was pushed with (OCIRepositories only; see OCILabel).
	Label   string
	Status  Status
	Updated time.Time
	// Pending reports a reconciliation that was requested but not yet
	// handled by the controller.
	Pending bool
	// ReconcileRequestedAt is the last reconciliation request, when its token
	// is a timestamp (as set by the flux CLI and this UI).
	ReconcileRequestedAt time.Time
	// RemoteTarget is the name of spec.kubeConfig.secretRef when a Kustomization
	// or HelmRelease deploys to a remote cluster instead of the local one.
	RemoteTarget string
	// AppliedBy is "namespace/name" of the Kustomization that applied the
	// object, from the labels kustomize-controller sets on what it applies.
	AppliedBy string
	// GateHold is the state of a freeze-gate hold on an OCIRepository
	// (GateHoldAnnotation), "held" or "releasing", and GatePipeline the
	// pipeline holding it: resuming it by hand would defeat the gate.
	GateHold, GatePipeline string
	// GateHeld: only the gate suspends it, on an artifact that was Ready,
	// so fleet health counts it as healthy, not as suspended.
	GateHeld bool
}

// Detail is one object in the detail drawer.
type Detail struct {
	Row
	Fields             []Field
	Conditions         []metav1.Condition
	Generation         int64
	ObservedGeneration int64
	// HasSource reports whether the object reconciles from another Flux
	// object, which "reconcile with source" refreshes first.
	HasSource bool
	// HasArtifact reports whether the object (a source) holds an artifact.
	HasArtifact bool
	// HasInventory reports whether the kind keeps an inventory of the
	// objects it applies (Kustomizations and HelmReleases).
	HasInventory bool
	Inventory    []InventoryGroup
	// History lists a HelmRelease's Helm release revisions, newest first.
	History []Release
	// HasDependencies reports whether the kind can depend on other objects
	// of its kind (spec.dependsOn): Kustomizations and HelmReleases.
	HasDependencies bool
	// DependsOn lists the objects this one waits for, and RequiredBy those
	// waiting for it; the store resolves their state.
	DependsOn  []Dependency
	RequiredBy []Dependency
}

// Release is one Helm release revision of a HelmRelease.
type Release struct {
	Revision   int
	Chart      string // name@version
	AppVersion string
	Status     string // deployed, superseded, failed, ...
	Action     string // install, upgrade, ...
	Deployed   time.Time
}

// InventoryCount is the number of objects in the inventory.
func (d Detail) InventoryCount() int {
	n := 0
	for _, g := range d.Inventory {
		n += len(g.Entries)
	}
	return n
}

// Reconcilable reports whether Flux reconciles the object at all: suspended
// objects are skipped, and static objects are never reconciled.
func (d Detail) Reconcilable() bool {
	return d.Status.State != StateSuspended && d.Status.State != StateStatic
}

// Kind describes a Flux resource type handled by the UI.
type Kind struct {
	ID       string   // API resource name, also used as URL segment and SSE event name
	Title    string   // plural display name
	Category Category // delivery, sources, automation, notifications, operator
	// Optional marks ecosystem CRDs (Image Automation, Notifications, Flux Operator)
	// that are hidden from the overview when not installed.
	Optional bool
	// Unstructured indicates the kind is watched and stored as *unstructured.Unstructured.
	Unstructured bool
	GVK          schema.GroupVersionKind
	// FallbackVersions lists alternate API versions tried during cluster discovery.
	FallbackVersions []string
	Columns          []string // headers of Row.Cells
	// Controller is the Flux controller reconciling this kind, as named by
	// its Deployment and its pods' "app" label.
	Controller string
	// UsedBy lists the kinds whose rows show the state of objects of this
	// kind, as their source.
	UsedBy []string

	newObject func() client.Object
	newList   func() client.ObjectList
	describe  func(client.Object) Detail
}

// Kinds lists the supported kinds in display order (Delivery first for
// triage-first visibility, then Sources, then Flux ecosystem CRDs).
var Kinds = append([]Kind{
	{
		ID:         "kustomizations",
		Category:   CategoryDelivery,
		Controller: "kustomize-controller",
		Title:      "Kustomizations",
		GVK:        kustomizev1.GroupVersion.WithKind(kustomizev1.KustomizationKind),
		Columns:    []string{"Source", "Path"},
		newObject:  func() client.Object { return &kustomizev1.Kustomization{} },
		newList:    func() client.ObjectList { return &kustomizev1.KustomizationList{} },
		describe:   describeAs(describeKustomization),
	},
	{
		ID:         "helmreleases",
		Category:   CategoryDelivery,
		Controller: "helm-controller",
		Title:      "HelmReleases",
		GVK:        helmv2.GroupVersion.WithKind(helmv2.HelmReleaseKind),
		Columns:    []string{"Chart", "Source", "App version"},
		newObject:  func() client.Object { return &helmv2.HelmRelease{} },
		newList:    func() client.ObjectList { return &helmv2.HelmReleaseList{} },
		describe:   describeAs(describeHelmRelease),
	},
	{
		ID:         "ocirepositories",
		Category:   CategorySources,
		Controller: "source-controller",
		UsedBy:     []string{"kustomizations", "helmreleases"},
		Title:      "OCIRepositories",
		GVK:        sourcev1.GroupVersion.WithKind(sourcev1.OCIRepositoryKind),
		Columns:    []string{"URL", "Ref"},
		newObject:  func() client.Object { return &sourcev1.OCIRepository{} },
		newList:    func() client.ObjectList { return &sourcev1.OCIRepositoryList{} },
		describe:   describeAs(describeOCIRepository),
	},
	{
		ID:         "gitrepositories",
		Category:   CategorySources,
		Controller: "source-controller",
		UsedBy:     []string{"kustomizations"},
		Title:      "GitRepositories",
		GVK:        sourcev1.GroupVersion.WithKind(sourcev1.GitRepositoryKind),
		Columns:    []string{"URL", "Ref"},
		newObject:  func() client.Object { return &sourcev1.GitRepository{} },
		newList:    func() client.ObjectList { return &sourcev1.GitRepositoryList{} },
		describe:   describeAs(describeGitRepository),
	},
	{
		ID:         "helmrepositories",
		Category:   CategorySources,
		Controller: "source-controller",
		Title:      "HelmRepositories",
		GVK:        sourcev1.GroupVersion.WithKind(sourcev1.HelmRepositoryKind),
		Columns:    []string{"URL", "Type"},
		newObject:  func() client.Object { return &sourcev1.HelmRepository{} },
		newList:    func() client.ObjectList { return &sourcev1.HelmRepositoryList{} },
		describe:   describeAs(describeHelmRepository),
	},
	{
		ID:         "helmcharts",
		Category:   CategorySources,
		Controller: "source-controller",
		UsedBy:     []string{"helmreleases"},
		Title:      "HelmCharts",
		GVK:        sourcev1.GroupVersion.WithKind(sourcev1.HelmChartKind),
		Columns:    []string{"Chart", "Version", "Source"},
		newObject:  func() client.Object { return &sourcev1.HelmChart{} },
		newList:    func() client.ObjectList { return &sourcev1.HelmChartList{} },
		describe:   describeAs(describeHelmChart),
	},
	{
		ID:         "buckets",
		Category:   CategorySources,
		Controller: "source-controller",
		UsedBy:     []string{"kustomizations"},
		Title:      "Buckets",
		GVK:        sourcev1.GroupVersion.WithKind(sourcev1.BucketKind),
		Columns:    []string{"Endpoint", "Bucket", "Provider"},
		newObject:  func() client.Object { return &sourcev1.Bucket{} },
		newList:    func() client.ObjectList { return &sourcev1.BucketList{} },
		describe:   describeAs(describeBucket),
	},
}, extraKinds...)

// KindByID returns the kind with the given ID.
func KindByID(id string) (Kind, bool) {
	for _, k := range Kinds {
		if k.ID == id {
			return k, true
		}
	}
	return Kind{}, false
}

// NewScheme returns a scheme with all supported Flux API groups registered.
func NewScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		sourcev1.AddToScheme,
		helmv2.AddToScheme,
		kustomizev1.AddToScheme,
	} {
		if err := add(s); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// NewObject returns an empty object of this kind.
func (k Kind) NewObject() client.Object { return k.newObject() }

// NewList returns an empty list of this kind.
func (k Kind) NewList() client.ObjectList { return k.newList() }

// NewObjectFor returns an empty object using gvk when this kind is unstructured.
func (k Kind) NewObjectFor(gvk schema.GroupVersionKind) client.Object {
	obj := k.newObject()
	if k.Unstructured && gvk.Version != "" {
		obj.GetObjectKind().SetGroupVersionKind(gvk)
	}
	return obj
}

// NewListFor returns an empty list using gvk when this kind is unstructured.
func (k Kind) NewListFor(gvk schema.GroupVersionKind) client.ObjectList {
	list := k.newList()
	if k.Unstructured && gvk.Version != "" {
		list.GetObjectKind().SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
	}
	return list
}

// Describe maps an object of this kind to its detail view model.
func (k Kind) Describe(obj client.Object) Detail {
	d := k.describe(obj)
	d.Kind = k.ID
	return d
}

// Rows maps every item of a list returned by NewList to a Row.
func (k Kind) Rows(list client.ObjectList) ([]Row, error) {
	items, err := apimeta.ExtractList(list)
	if err != nil {
		return nil, err
	}
	rows := make([]Row, 0, len(items))
	for _, item := range items {
		obj, ok := item.(client.Object)
		if !ok {
			return nil, fmt.Errorf("unexpected item type %T in %s list", item, k.ID)
		}
		rows = append(rows, k.Describe(obj).Row)
	}
	return rows, nil
}

func describeAs[T client.Object](f func(T) Detail) func(client.Object) Detail {
	return func(obj client.Object) Detail { return f(obj.(T)) }
}
