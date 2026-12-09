package store

import (
	"context"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

func TestSpecChangePending(t *testing.T) {
	ready := func(observed int64) []metav1.Condition {
		return []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, ObservedGeneration: observed}}
	}
	for _, tc := range []struct {
		name     string
		d        flux.Detail
		expected bool
	}{
		{"failed first reconcile leaves -1", flux.Detail{Generation: 1, ObservedGeneration: -1}, false},
		{"up to date", flux.Detail{Generation: 2, ObservedGeneration: 2}, false},
		{"lagging", flux.Detail{Generation: 3, ObservedGeneration: 2, Conditions: ready(2)}, true},
		{"condition saw the new generation", flux.Detail{Generation: 3, ObservedGeneration: 2, Conditions: ready(3)}, false},
	} {
		if got := specChangePending(tc.d); got != tc.expected {
			t.Errorf("%s: specChangePending = %v, want %v", tc.name, got, tc.expected)
		}
	}
}

// A HelmRelease whose install timed out has no inventory yet; its pods'
// ImagePullBackOff must still headline the diagnosis.
func TestDiagnoseReportsPodProblems(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	hr := &helmv2.HelmRelease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "crashy", Generation: 1},
		Status: helmv2.HelmReleaseStatus{
			ObservedGeneration: -1,
			Failures:           2,
			Conditions: []metav1.Condition{{
				Type: "Ready", Status: metav1.ConditionFalse, Reason: "RetriesExceeded",
				Message: "Failed to install after 2 attempt(s)",
			}},
		},
	}
	st := New(fake.NewClientBuilder().WithScheme(scheme).WithObjects(hr).Build(), nil, "helmreleases")
	labels := map[string]string{"app": "crashy"}
	st.clientset = k8sfake.NewClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "crashy-podinfo", Labels: map[string]string{
				"helm.toolkit.fluxcd.io/name": "crashy", "helm.toolkit.fluxcd.io/namespace": "apps",
			}},
			Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: labels}},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "crashy-podinfo-abc", Labels: labels},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "podinfo", Image: "ghcr.io/example/missing:0.0.0",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "Back-off pulling image"}},
			}}},
		},
	)

	k, _ := flux.KindByID("helmreleases")
	d := st.Diagnose(context.Background(), k, "apps", "crashy")
	if d == nil || d.Severity != "error" {
		t.Fatalf("diagnosis = %+v", d)
	}
	if !strings.Contains(d.Headline, "ImagePullBackOff") {
		t.Errorf("headline %q does not name the pod problem", d.Headline)
	}
	for _, c := range d.Checks {
		if c.Title == "Pending spec change" {
			t.Errorf("false pending-spec-change finding: %+v", c)
		}
		if strings.Contains(c.Title, "lock") {
			t.Errorf("retries-exhausted release reported as a lock: %+v", c)
		}
	}
}

