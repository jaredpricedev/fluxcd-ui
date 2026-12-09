package store

import (
	"context"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

func TestWorkloadImages(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	hr := &helmv2.HelmRelease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web"},
		Status: helmv2.HelmReleaseStatus{Inventory: &helmv2.ResourceInventory{Entries: []helmv2.ResourceRef{
			{ID: "apps_web_apps_Deployment", Version: "v1"},
			{ID: "apps_web__Service", Version: "v1"},
		}}},
	}
	k, _ := flux.KindByID("helmreleases")
	st := New(fake.NewClientBuilder().WithScheme(scheme).WithObjects(hr).Build(), nil, "helmreleases")

	// Without a clientset (demo mode) there is nothing to report, and no error.
	if imgs, err := st.WorkloadImages(context.Background(), k, "apps", "web"); err != nil || imgs != nil {
		t.Fatalf("without a clientset: %v, %v", imgs, err)
	}

	labels := map[string]string{"app": "web"}
	st.clientset = k8sfake.NewClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: labels},
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{{Name: "migrate", Image: "ghcr.io/example/migrate:1.0.0"}},
					Containers:     []corev1.Container{{Name: "web", Image: "ghcr.io/example/web:1.2.3"}},
				}},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web-1", Labels: labels},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "web", ImageID: "docker-pullable://ghcr.io/example/web@sha256:bbb",
			}}},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web-2", Labels: labels},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "web", ImageID: "ghcr.io/example/web@sha256:aaa",
			}}},
		},
	)
	imgs, err := st.WorkloadImages(context.Background(), k, "apps", "web")
	if err != nil {
		t.Fatal(err)
	}
	if len(imgs) != 2 {
		t.Fatalf("images = %+v, want 2", imgs)
	}
	if got := imgs[0]; got.Container != "migrate" || !got.Init || got.Image != "ghcr.io/example/migrate:1.0.0" || len(got.Digests) != 0 {
		t.Errorf("init container = %+v", got)
	}
	got := imgs[1]
	if got.Workload != "Deployment/apps/web" || got.Image != "ghcr.io/example/web:1.2.3" {
		t.Errorf("container = %+v", got)
	}
	if len(got.Digests) != 2 || got.Digests[0] != "sha256:aaa" || got.Digests[1] != "sha256:bbb" {
		t.Errorf("digests = %v, want both pods' digests sorted", got.Digests)
	}
}

func TestImageDigest(t *testing.T) {
	for in, want := range map[string]string{
		"docker-pullable://ghcr.io/x/y@sha256:abc": "sha256:abc",
		"sha256:def":              "sha256:def",
		"containerd://sha256:123": "sha256:123",
		"":                        "",
		"ghcr.io/x/y:latest":      "",
	} {
		if got := imageDigest(in); got != want {
			t.Errorf("imageDigest(%q) = %q, want %q", in, got, want)
		}
	}
}
