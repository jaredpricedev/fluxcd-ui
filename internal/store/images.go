package store

import (
	"cmp"
	"context"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// maxImageWorkloads bounds the workloads whose images are read for one object.
const maxImageWorkloads = 20

// WorkloadImage is one container of a workload a Flux object manages.
type WorkloadImage struct {
	Workload  string // Kind/namespace/name
	Container string
	Init      bool
	Image     string // as set in the pod template
	// Digests are the image digests the workload's pods run (from their
	// containers' imageID), sorted. More than one means a rollout is under
	// way or pods run different builds of a mutable tag.
	Digests []string
}

// WorkloadImages returns the container images of the Deployments,
// StatefulSets and DaemonSets an object manages, with the digests their
// running pods report. It returns nothing when the store cannot read
// workloads (no clientset, as in demo mode).
func (s *Store) WorkloadImages(ctx context.Context, k flux.Kind, namespace, name string) ([]WorkloadImage, error) {
	if s.clientset == nil {
		return nil, nil
	}
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return nil, err
	}
	detail := k.Describe(obj)

	var out []WorkloadImage
	for _, r := range s.managedWorkloads(ctx, obj, detail, maxImageWorkloads) {
		tmpl, sel, ok := s.podTemplate(ctx, r)
		if !ok {
			continue
		}
		digests := map[string]map[string]bool{} // container -> digests
		if pods, err := s.listPodsBySelector(ctx, r.ns, sel); err == nil {
			for _, p := range pods {
				for _, st := range append(slices.Clone(p.Status.InitContainerStatuses), p.Status.ContainerStatuses...) {
					if d := imageDigest(st.ImageID); d != "" {
						if digests[st.Name] == nil {
							digests[st.Name] = map[string]bool{}
						}
						digests[st.Name][d] = true
					}
				}
			}
		}
		workload := r.kind + "/" + r.ns + "/" + r.name
		add := func(c corev1.Container, init bool) {
			wi := WorkloadImage{Workload: workload, Container: c.Name, Init: init, Image: c.Image}
			for d := range digests[c.Name] {
				wi.Digests = append(wi.Digests, d)
			}
			slices.Sort(wi.Digests)
			out = append(out, wi)
		}
		for _, c := range tmpl.InitContainers {
			add(c, true)
		}
		for _, c := range tmpl.Containers {
			add(c, false)
		}
	}
	slices.SortStableFunc(out, func(a, b WorkloadImage) int {
		return cmp.Or(cmp.Compare(a.Workload, b.Workload), cmp.Compare(a.Container, b.Container))
	})
	return out, nil
}

// podTemplate reads a workload's pod template and pod selector.
func (s *Store) podTemplate(ctx context.Context, r workloadRef) (corev1.PodSpec, *metav1.LabelSelector, bool) {
	switch r.kind {
	case "Deployment":
		if d, err := s.clientset.AppsV1().Deployments(r.ns).Get(ctx, r.name, metav1.GetOptions{}); err == nil {
			return d.Spec.Template.Spec, d.Spec.Selector, true
		}
	case "StatefulSet":
		if d, err := s.clientset.AppsV1().StatefulSets(r.ns).Get(ctx, r.name, metav1.GetOptions{}); err == nil {
			return d.Spec.Template.Spec, d.Spec.Selector, true
		}
	case "DaemonSet":
		if d, err := s.clientset.AppsV1().DaemonSets(r.ns).Get(ctx, r.name, metav1.GetOptions{}); err == nil {
			return d.Spec.Template.Spec, d.Spec.Selector, true
		}
	}
	return corev1.PodSpec{}, nil, false
}

// imageDigest extracts the digest from a container status' imageID, such as
// "docker-pullable://ghcr.io/org/app@sha256:…" or a bare "sha256:…".
func imageDigest(imageID string) string {
	if _, d, ok := strings.Cut(imageID, "@"); ok {
		return d
	}
	if i := strings.LastIndex(imageID, "sha256:"); i >= 0 {
		return imageID[i:]
	}
	return ""
}
