package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// ControllerStatus reports the health of one Flux controller deployment/pod set.
type ControllerStatus struct {
	Name      string
	Ready     int
	Total     int
	Restarts  int32
	Version   string
	Healthy   bool
	Message   string
	StartedAt time.Time
}

// ContainerDiag summarizes a single container inside a Pod.
type ContainerDiag struct {
	Name         string
	Image        string
	Ready        bool
	RestartCount int32
	State        string // Running, Waiting, Terminated
	Reason       string // CrashLoopBackOff, ImagePullBackOff, OOMKilled, ...
	Message      string
	ExitCode     int32
}

// PodDiag summarizes a Pod managed by a Deployment/StatefulSet/DaemonSet/Job.
type PodDiag struct {
	Name       string
	Namespace  string
	Phase      string
	Ready      string // e.g. "1/1"
	Restarts   int32
	Node       string
	Age        time.Time
	Problem    bool
	Containers []ContainerDiag
}

// WorkloadDetail holds live Pod status and Pod events for a managed workload.
type WorkloadDetail struct {
	Kind       string
	Namespace  string
	Name       string
	Pods       []PodDiag
	Events     []Event
	CanRestart bool
}

// DiffLine is one line in a unified diff.
type DiffLine struct {
	Kind string // "ctx", "add", "del", "hunk"
	Text string
}

// ReleaseDiff compares two Helm release revisions' values and manifests.
type ReleaseDiff struct {
	Name          string
	Namespace     string
	FromRevision  int
	ToRevision    int
	FromChart     string
	ToChart       string
	ValuesDiff    []DiffLine
	ManifestDiff  []DiffLine
	ValuesChanged bool
	ManifestCount int // changed lines in manifest
}

var knownControllers = []string{
	"source-controller",
	"kustomize-controller",
	"helm-controller",
	"notification-controller",
	"image-reflector-controller",
	"image-automation-controller",
	"flux-operator",
}

// ControllerHealth lists Flux controller pods in fluxNamespace and rolls up
// their readiness, restarts, and image versions.
func (s *Store) ControllerHealth(ctx context.Context) ([]ControllerStatus, error) {
	if s.clientset == nil {
		return nil, ErrLogsUnavailable
	}
	if werr := s.WatchErr(); werr != nil {
		return nil, fmt.Errorf("cluster unreachable: %s", ShortWatchErr(werr))
	}
	listCtx, cancel := context.WithTimeout(ctx, healthProbeTimeout)
	defer cancel()
	pods, err := s.clientset.CoreV1().Pods(s.fluxNamespace).List(listCtx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing controller pods in %s: %w", s.fluxNamespace, err)
	}
	byApp := map[string]*ControllerStatus{}
	for _, pod := range pods.Items {
		app := cmp.Or(pod.Labels["app"], pod.Labels["app.kubernetes.io/name"])
		if app == "" {
			continue
		}
		if !slices.Contains(knownControllers, app) && !strings.Contains(app, "controller") && !strings.Contains(app, "flux") {
			continue
		}
		cs := byApp[app]
		if cs == nil {
			cs = &ControllerStatus{Name: app, Healthy: true}
			byApp[app] = cs
		}
		cs.Total++
		podReady := false
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				podReady = true
			}
		}
		if podReady {
			cs.Ready++
		} else {
			cs.Healthy = false
		}
		for _, c := range pod.Spec.Containers {
			if cs.Version == "" {
				cs.Version = imageTag(c.Image)
			}
		}
		for _, st := range pod.Status.ContainerStatuses {
			cs.Restarts += st.RestartCount
			if st.State.Waiting != nil && st.State.Waiting.Reason != "" {
				cs.Healthy = false
				cs.Message = st.State.Waiting.Reason
			}
		}
		if pod.Status.StartTime != nil && (cs.StartedAt.IsZero() || pod.Status.StartTime.Time.After(cs.StartedAt)) {
			cs.StartedAt = pod.Status.StartTime.Time
		}
	}

	out := make([]ControllerStatus, 0, len(byApp))
	for _, name := range knownControllers {
		if cs, ok := byApp[name]; ok {
			out = append(out, *cs)
			delete(byApp, name)
		}
	}
	for _, cs := range byApp {
		out = append(out, *cs)
	}
	return out, nil
}

// WorkloadPods inspects the Pods and recent events belonging to a managed
// Deployment, StatefulSet, DaemonSet, Job, or Pod.
func (s *Store) WorkloadPods(ctx context.Context, kind, namespace, name string) (*WorkloadDetail, error) {
	if s.clientset == nil {
		return nil, errors.New("workload inspection is not available")
	}
	wd := &WorkloadDetail{
		Kind:       kind,
		Namespace:  namespace,
		Name:       name,
		CanRestart: kind == "Deployment" || kind == "StatefulSet" || kind == "DaemonSet",
	}

	var pods []corev1.Pod
	switch kind {
	case "Pod":
		p, err := s.clientset.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		pods = []corev1.Pod{*p}
	case "Deployment":
		d, err := s.clientset.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		pods, err = s.listPodsBySelector(ctx, namespace, d.Spec.Selector)
		if err != nil {
			return nil, err
		}
	case "StatefulSet":
		ss, err := s.clientset.AppsV1().StatefulSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		pods, err = s.listPodsBySelector(ctx, namespace, ss.Spec.Selector)
		if err != nil {
			return nil, err
		}
	case "DaemonSet":
		ds, err := s.clientset.AppsV1().DaemonSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		pods, err = s.listPodsBySelector(ctx, namespace, ds.Spec.Selector)
		if err != nil {
			return nil, err
		}
	case "Job":
		j, err := s.clientset.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		pods, err = s.listPodsBySelector(ctx, namespace, j.Spec.Selector)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("workload pod inspection not supported for kind %q", kind)
	}

	podNames := map[string]bool{name: true}
	for _, p := range pods {
		podNames[p.Name] = true
		wd.Pods = append(wd.Pods, summarizePod(p))
	}
	slices.SortFunc(wd.Pods, func(a, b PodDiag) int {
		if a.Problem != b.Problem {
			if a.Problem {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.Name, b.Name)
	})

	// Fetch recent Warning & Normal events in this namespace for the workload & its pods.
	if evList, err := s.clientset.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{}); err == nil {
		for i := range evList.Items {
			e := &evList.Items[i]
			if !podNames[e.InvolvedObject.Name] {
				continue
			}
			wd.Events = append(wd.Events, Event{
				Object:   ObjectRef{Kind: e.InvolvedObject.Kind, Namespace: e.InvolvedObject.Namespace, Name: e.InvolvedObject.Name},
				Type:     e.Type,
				Reason:   e.Reason,
				Message:  e.Message,
				Count:    max(e.Count, 1),
				LastSeen: lastSeen(e),
			})
		}
		slices.SortFunc(wd.Events, func(a, b Event) int { return b.LastSeen.Compare(a.LastSeen) })
		if len(wd.Events) > 20 {
			wd.Events = wd.Events[:20]
		}
	}
	return wd, nil
}

func (s *Store) listPodsBySelector(ctx context.Context, namespace string, sel *metav1.LabelSelector) ([]corev1.Pod, error) {
	if sel == nil {
		return nil, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return nil, err
	}
	list, err := s.clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.Selector.String(selector),
	})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func summarizePod(p corev1.Pod) PodDiag {
	readyCount := 0
	var restarts int32
	problem := p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodPending || p.Status.Phase == corev1.PodUnknown
	containers := make([]ContainerDiag, 0, len(p.Status.ContainerStatuses)+len(p.Status.InitContainerStatuses))
	for _, st := range append(slices.Clone(p.Status.InitContainerStatuses), p.Status.ContainerStatuses...) {
		restarts += st.RestartCount
		cd := ContainerDiag{
			Name:         st.Name,
			Image:        st.Image,
			Ready:        st.Ready,
			RestartCount: st.RestartCount,
			State:        "Running",
		}
		if st.State.Waiting != nil {
			cd.State = "Waiting"
			cd.Reason = st.State.Waiting.Reason
			cd.Message = st.State.Waiting.Message
			problem = true
		} else if st.State.Terminated != nil {
			cd.State = "Terminated"
			cd.Reason = st.State.Terminated.Reason
			cd.Message = st.State.Terminated.Message
			cd.ExitCode = st.State.Terminated.ExitCode
			if st.State.Terminated.ExitCode != 0 {
				problem = true
			}
		} else if st.LastTerminationState.Terminated != nil && st.RestartCount > 0 {
			cd.Reason = "last: " + st.LastTerminationState.Terminated.Reason
			cd.ExitCode = st.LastTerminationState.Terminated.ExitCode
		}
		containers = append(containers, cd)
	}
	for _, st := range p.Status.ContainerStatuses {
		if st.Ready {
			readyCount++
		} else {
			problem = true
		}
	}
	return PodDiag{
		Name:       p.Name,
		Namespace:  p.Namespace,
		Phase:      string(p.Status.Phase),
		Ready:      fmt.Sprintf("%d/%d", readyCount, len(p.Spec.Containers)),
		Restarts:   restarts,
		Node:       p.Spec.NodeName,
		Age:        p.CreationTimestamp.Time,
		Problem:    problem,
		Containers: containers,
	}
}

// PodLogs returns recent log lines for one container of a Pod.
func (s *Store) PodLogs(ctx context.Context, namespace, pod, container string, previous bool, tail int64) (string, error) {
	if s.clientset == nil {
		return "", ErrLogsUnavailable
	}
	if tail <= 0 || tail > 2000 {
		tail = 300
	}
	opts := &corev1.PodLogOptions{
		Container:  container,
		Previous:   previous,
		TailLines:  &tail,
		Timestamps: true,
	}
	stream, err := s.clientset.CoreV1().Pods(namespace).GetLogs(pod, opts).Stream(ctx)
	if err != nil {
		return "", err
	}
	defer stream.Close()
	raw, err := io.ReadAll(io.LimitReader(stream, 512<<10))
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// RolloutRestart triggers a rolling restart on a Deployment, StatefulSet, or DaemonSet.
func (s *Store) RolloutRestart(ctx context.Context, kind, namespace, name string) error {
	if s.clientset == nil {
		return errors.New("workload restart is not available")
	}
	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]string{
						"kubectl.kubernetes.io/restartedAt": time.Now().UTC().Format(time.RFC3339),
					},
				},
			},
		},
	})
	if err != nil {
		return err
	}
	switch kind {
	case "Deployment":
		_, err = s.clientset.AppsV1().Deployments(namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	case "StatefulSet":
		_, err = s.clientset.AppsV1().StatefulSets(namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	case "DaemonSet":
		_, err = s.clientset.AppsV1().DaemonSets(namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	default:
		return fmt.Errorf("rollout restart not supported for %s", kind)
	}
	return err
}

// HelmReleaseRevision reads a specific revision of a HelmRelease from its
// Helm Secret (sh.helm.release.v1.<name>.v<revision>).
func (s *Store) HelmReleaseRevision(ctx context.Context, namespace, name string, revision int) (*ReleaseContent, error) {
	if s.clientset == nil {
		return nil, ErrReleaseContentUnavailable
	}
	hr := &helmv2.HelmRelease{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, hr); err != nil {
		return nil, err
	}
	var snap *helmv2.Snapshot
	for _, h := range hr.Status.History {
		if h != nil && h.Version == revision {
			snap = h
			break
		}
	}
	if snap == nil {
		return nil, fmt.Errorf("revision %d not found in HelmRelease %s/%s history", revision, namespace, name)
	}
	storage := cmp.Or(hr.Status.StorageNamespace, hr.GetStorageNamespace())
	secretName := "sh.helm.release.v1." + snap.Name + ".v" + strconv.Itoa(snap.Version)
	secret, err := s.clientset.CoreV1().Secrets(storage).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("reading Secret %s/%s: %w", storage, secretName, err)
	}
	if secret.Type != helmReleaseType {
		return nil, fmt.Errorf("the Secret %s/%s is of type %q, not a Helm release", storage, secretName, secret.Type)
	}
	rel, err := decodeRelease(secret.Data["release"])
	if err != nil {
		return nil, err
	}
	c := &ReleaseContent{
		Name:      snap.Name,
		Namespace: storage,
		Revision:  rel.Version,
		Chart:     rel.Chart.Metadata.Name + "@" + rel.Chart.Metadata.Version,
		Status:    rel.Info.Status,
		Manifest:  rel.Manifest,
	}
	if len(rel.Config) > 0 {
		if values, err := yaml.JSONToYAML(rel.Config); err == nil {
			if v := string(values); v != "{}\n" && v != "null\n" {
				c.Values = v
			}
		}
	}
	return c, nil
}

// HelmReleaseDiff computes a unified values and manifest diff between two
// revisions of a HelmRelease.
func (s *Store) HelmReleaseDiff(ctx context.Context, namespace, name string, fromRev, toRev int) (*ReleaseDiff, error) {
	from, err := s.HelmReleaseRevision(ctx, namespace, name, fromRev)
	if err != nil {
		return nil, err
	}
	to, err := s.HelmReleaseRevision(ctx, namespace, name, toRev)
	if err != nil {
		return nil, err
	}
	return DiffReleaseContents(from, to), nil
}

// DiffReleaseContents builds a ReleaseDiff from two decoded release contents.
func DiffReleaseContents(from, to *ReleaseContent) *ReleaseDiff {
	valDiff := UnifiedLineDiff(from.Values, to.Values, 3)
	manDiff := UnifiedLineDiff(from.Manifest, to.Manifest, 3)
	valChanged := false
	for _, l := range valDiff {
		if l.Kind == "add" || l.Kind == "del" {
			valChanged = true
			break
		}
	}
	manChanged := 0
	for _, l := range manDiff {
		if l.Kind == "add" || l.Kind == "del" {
			manChanged++
		}
	}
	return &ReleaseDiff{
		Name:          to.Name,
		Namespace:     to.Namespace,
		FromRevision:  from.Revision,
		ToRevision:    to.Revision,
		FromChart:     from.Chart,
		ToChart:       to.Chart,
		ValuesDiff:    valDiff,
		ManifestDiff:  manDiff,
		ValuesChanged: valChanged,
		ManifestCount: manChanged,
	}
}

// UnifiedLineDiff computes a clean LCS-based unified diff with context lines.
// Inputs are capped to keep latency bounded for huge Helm manifests.
func UnifiedLineDiff(aText, bText string, contextLines int) []DiffLine {
	if aText == bText {
		return nil
	}
	a := splitLines(aText, 4000)
	b := splitLines(bText, 4000)
	// Fast prefix/suffix trimming.
	start := 0
	for start < len(a) && start < len(b) && a[start] == b[start] {
		start++
	}
	endA, endB := len(a), len(b)
	for endA > start && endB > start && a[endA-1] == b[endB-1] {
		endA--
		endB--
	}

	// Build raw ops for the differing middle via simple LCS when small, or
	// linear hunk when very large.
	var ops []DiffLine
	for i := 0; i < start; i++ {
		ops = append(ops, DiffLine{Kind: "ctx", Text: a[i]})
	}
	midA, midB := a[start:endA], b[start:endB]
	if len(midA)*len(midB) <= 500000 {
		ops = append(ops, lcsDiff(midA, midB)...)
	} else {
		for _, l := range midA {
			ops = append(ops, DiffLine{Kind: "del", Text: l})
		}
		for _, l := range midB {
			ops = append(ops, DiffLine{Kind: "add", Text: l})
		}
	}
	for i := endA; i < len(a); i++ {
		ops = append(ops, DiffLine{Kind: "ctx", Text: a[i]})
	}

	// Filter to hunks around changed lines.
	keep := make([]bool, len(ops))
	for i, op := range ops {
		if op.Kind != "ctx" {
			for j := max(0, i-contextLines); j <= min(len(ops)-1, i+contextLines); j++ {
				keep[j] = true
			}
		}
	}
	var out []DiffLine
	skipping := false
	for i, op := range ops {
		if keep[i] {
			if skipping && len(out) > 0 {
				out = append(out, DiffLine{Kind: "hunk", Text: "···"})
			}
			skipping = false
			out = append(out, op)
		} else {
			skipping = true
		}
	}
	return out
}

func lcsDiff(a, b []string) []DiffLine {
	m, n := len(a), len(b)
	dp := make([][]int, m+1)
	for i := range dp {
		dp[i] = make([]int, n+1)
	}
	for i := m - 1; i >= 0; i-- {
		for j := n - 1; j >= 0; j-- {
			if a[i] == b[j] {
				dp[i][j] = dp[i+1][j+1] + 1
			} else if dp[i+1][j] >= dp[i][j+1] {
				dp[i][j] = dp[i+1][j]
			} else {
				dp[i][j] = dp[i][j+1]
			}
		}
	}
	var out []DiffLine
	i, j := 0, 0
	for i < m && j < n {
		switch {
		case a[i] == b[j]:
			out = append(out, DiffLine{Kind: "ctx", Text: a[i]})
			i++
			j++
		case dp[i+1][j] >= dp[i][j+1]:
			out = append(out, DiffLine{Kind: "del", Text: a[i]})
			i++
		default:
			out = append(out, DiffLine{Kind: "add", Text: b[j]})
			j++
		}
	}
	for ; i < m; i++ {
		out = append(out, DiffLine{Kind: "del", Text: a[i]})
	}
	for ; j < n; j++ {
		out = append(out, DiffLine{Kind: "add", Text: b[j]})
	}
	return out
}

func splitLines(s string, maxLines int) []string {
	if s == "" {
		return nil
	}
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > maxLines {
		lines = append(lines[:maxLines], fmt.Sprintf("... (%d more lines truncated)", len(lines)-maxLines))
	}
	return lines
}

// FilterLogLines filters controller logs by minimum/exact level and substring query.
func FilterLogLines(lines []LogLine, level, query string) []LogLine {
	level = strings.ToLower(strings.TrimSpace(level))
	query = strings.ToLower(strings.TrimSpace(query))
	if level == "" && query == "" {
		return lines
	}
	out := make([]LogLine, 0, len(lines))
	for _, l := range lines {
		if level != "" && strings.ToLower(l.Level) != level {
			continue
		}
		if query != "" && !strings.Contains(strings.ToLower(l.Message+" "+l.Error), query) {
			continue
		}
		out = append(out, l)
	}
	return out
}

func imageTag(img string) string {
	if img == "" {
		return ""
	}
	if head, _, ok := strings.Cut(img, "@"); ok {
		img = head
	}
	if i := strings.LastIndex(img, ":"); i > strings.LastIndex(img, "/") {
		return img[i+1:]
	}
	return "latest"
}

// Ensure appsv1 and batchv1 types stay referenced for workload helpers.
var (
	_ *appsv1.Deployment
	_ *batchv1.Job
)

// RestartedAt reads only the pod-template annotation shown in a restart preview.
func (s *Store) RestartedAt(ctx context.Context, kind, namespace, name string) (string, error) {
	if s.clientset == nil {
		return "", errors.New("workload restart is not available")
	}
	api := s.clientset.AppsV1()
	const key = "kubectl.kubernetes.io/restartedAt"
	switch kind {
	case "Deployment":
		obj, err := api.Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", err
		}
		return obj.Spec.Template.Annotations[key], nil
	case "DaemonSet":
		obj, err := api.DaemonSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", err
		}
		return obj.Spec.Template.Annotations[key], nil
	case "StatefulSet":
		obj, err := api.StatefulSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", err
		}
		return obj.Spec.Template.Annotations[key], nil
	default:
		return "", fmt.Errorf("rollout restart not supported for %s", kind)
	}
}
