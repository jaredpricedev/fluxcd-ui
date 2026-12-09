package store

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// ChainStep is one hop in a causal failure trace leading to an object's status.
type ChainStep struct {
	KindID    string
	Kind      string
	Namespace string
	Name      string
	Relation  string // "root-cause", "source", "dependsOn", "target"
	State     flux.State
	Message   string
	Found     bool
}

// DiagnosticCheck is one actionable finding or remediation hint.
type DiagnosticCheck struct {
	Severity string // "error", "warn", "info"
	Title    string
	Detail   string
	Hint     string
	Action   string // optional suggested UI action: "reset", "force-reconcile", "reconcile-with-source"
}

// CLICommand is a copy-ready flux/kubectl troubleshooting command.
type CLICommand struct {
	Label   string
	Command string
}

// Diagnosis summarizes why a Flux object is unhealthy (or confirms it is healthy)
// along with causal root-cause steps and copyable CLI commands.
type Diagnosis struct {
	Severity    string // "ok", "warn", "error"
	Headline    string
	CausalChain []ChainStep
	Checks      []DiagnosticCheck
	CLICommands []CLICommand
}

// Diagnose inspects an object's upstream source chain, transitive dependsOn
// blockers, referenced Secrets/ConfigMaps, Helm remediation state, and error
// patterns to produce a 1-click root-cause diagnosis.
func (s *Store) Diagnose(ctx context.Context, k flux.Kind, namespace, name string) *Diagnosis {
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return nil
	}
	detail := k.Describe(obj)
	_ = s.ResolveDependencies(ctx, k, &detail)

	diag := &Diagnosis{
		Severity:    "ok",
		Headline:    "Healthy and reconciled.",
		CLICommands: buildCLICommands(k, namespace, name),
	}

	if detail.Status.State == flux.StateSuspended {
		diag.Severity = "warn"
		diag.Headline = "Reconciliation is suspended — Flux is ignoring changes until resumed."
		return diag
	}

	// 1. Check generation lag.
	if specChangePending(detail) {
		diag.Checks = append(diag.Checks, DiagnosticCheck{
			Severity: "warn",
			Title:    "Pending spec change",
			Detail:   fmt.Sprintf("Generation %d has not yet been reconciled (observed %d).", detail.Generation, detail.ObservedGeneration),
			Hint:     "Click Reconcile or wait for the controller queue to catch up.",
		})
	}

	// 2. Walk upstream source chain.
	srcRefs, _ := s.sources(ctx, obj, true)
	for _, ref := range srcRefs {
		sk, ok := flux.KindByGroupKind(ref.GroupResource().Group, ref.Kind)
		if !ok {
			continue
		}
		sd, err := s.Get(ctx, sk, ref.Namespace, ref.Name)
		if apierrors.IsNotFound(err) {
			diag.Severity = "error"
			diag.CausalChain = append(diag.CausalChain, ChainStep{
				KindID: sk.ID, Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name,
				Relation: "root-cause", State: flux.StateFailed, Message: "Referenced source does not exist",
			})
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    fmt.Sprintf("Missing upstream %s", ref.Kind),
				Detail:   fmt.Sprintf("%s %s/%s was not found in the cluster.", ref.Kind, ref.Namespace, ref.Name),
				Hint:     "Verify spec.sourceRef / spec.chartRef name and namespace (and cross-namespace RBAC if applicable).",
			})
			continue
		}
		if err == nil && sd.Status.State == flux.StateFailed {
			diag.Severity = "error"
			diag.CausalChain = append(diag.CausalChain, ChainStep{
				KindID: sk.ID, Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name,
				Relation: "source", State: sd.Status.State, Message: sd.Status.Message, Found: true,
			})
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    fmt.Sprintf("Upstream %s %s/%s failed", ref.Kind, ref.Namespace, ref.Name),
				Detail:   sd.Status.Message,
				Hint:     hintForMessage(sd.Status.Message),
				Action:   "reconcile-with-source",
			})
		}
	}

	// 3. Walk transitive dependsOn blockers (detecting cycles).
	visited := map[string]bool{namespace + "/" + name: true}
	s.walkDependsOnBlockers(ctx, k, detail.DependsOn, visited, diag)

	// 4. Kind-specific deep checks (Helm retries, secretRef, substituteFrom).
	switch o := obj.(type) {
	case *helmv2.HelmRelease:
		msg := strings.ToLower(detail.Status.Message)
		switch {
		case strings.Contains(msg, "another operation"):
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    "Helm release is locked by another operation",
				Detail:   detail.Status.Message,
				Hint:     "A previous install or upgrade was interrupted and left the release pending. Reset the HelmRelease to let Flux recover it.",
				Action:   "reset",
			})
		case o.Status.Failures > 0 || strings.Contains(msg, "retries") || strings.Contains(msg, "failed to install") || strings.Contains(msg, "failed to upgrade"):
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    "Helm install/upgrade failed",
				Detail:   cmp.Or(detail.Status.Message, fmt.Sprintf("HelmRelease has %d recorded failure(s).", o.Status.Failures)),
				Hint:     "Fix the cause (see the workload findings and events), then Reset to clear exhausted retries or Force Reconcile to retry.",
				Action:   "reset",
			})
		}
		if o.Spec.KubeConfig != nil && o.Spec.KubeConfig.SecretRef.Name != "" {
			s.checkSecretExists(ctx, o.Namespace, o.Spec.KubeConfig.SecretRef.Name, "spec.kubeConfig.secretRef", diag)
		}
	case *kustomizev1.Kustomization:
		if o.Spec.PostBuild != nil {
			for _, sub := range o.Spec.PostBuild.SubstituteFrom {
				if sub.Kind == "ConfigMap" {
					s.checkConfigMapExists(ctx, o.Namespace, sub.Name, "spec.postBuild.substituteFrom", sub.Optional, diag)
				}
			}
		}
		if o.Spec.Decryption != nil && o.Spec.Decryption.SecretRef != nil && o.Spec.Decryption.SecretRef.Name != "" {
			s.checkSecretExists(ctx, o.Namespace, o.Spec.Decryption.SecretRef.Name, "spec.decryption.secretRef", diag)
		}
	case *sourcev1.OCIRepository:
		if o.Spec.SecretRef != nil && o.Spec.SecretRef.Name != "" {
			s.checkSecretExists(ctx, o.Namespace, o.Spec.SecretRef.Name, "spec.secretRef", diag)
		}
	case *sourcev1.GitRepository:
		if o.Spec.SecretRef != nil && o.Spec.SecretRef.Name != "" {
			s.checkSecretExists(ctx, o.Namespace, o.Spec.SecretRef.Name, "spec.secretRef", diag)
		}
	}

	// 5. Look at the workloads it manages: a pod that cannot pull its image
	// or keeps crashing is usually the real reason a release or
	// Kustomization fails its health checks.
	if detail.Status.State == flux.StateFailed || detail.Status.State == flux.StateProgressing {
		if wl := s.workloadProblems(ctx, obj, detail); len(wl) > 0 {
			diag.Severity = "error"
			diag.Checks = append(wl, diag.Checks...)
		}
	}

	// 6. Analyze object's own error message if failing/progressing.
	if detail.Status.State == flux.StateFailed {
		diag.Severity = "error"
		if hint := hintForMessage(detail.Status.Message); hint != "" {
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    cmp.Or(detail.Status.Reason, "Reconciliation failed"),
				Detail:   detail.Status.Message,
				Hint:     hint,
				Action:   "force-reconcile",
			})
		}
		diag.CausalChain = append(diag.CausalChain, ChainStep{
			KindID: k.ID, Kind: k.GVK.Kind, Namespace: namespace, Name: name,
			Relation: "target", State: detail.Status.State, Message: detail.Status.Message, Found: true,
		})
	} else if detail.Status.State == flux.StateProgressing {
		if diag.Severity == "ok" {
			diag.Severity = "warn"
			diag.Headline = "Reconciliation in progress — waiting on controller or readiness checks."
		}
	}

	// Pick the clearest root-cause headline.
	if len(diag.CausalChain) > 1 {
		root := diag.CausalChain[0]
		diag.Headline = fmt.Sprintf("Root cause: %s %s/%s (%s) — %s", root.Kind, root.Namespace, root.Name, root.State, root.Message)
	} else if len(diag.Checks) > 0 && diag.Severity == "error" {
		diag.Headline = diag.Checks[0].Title + ": " + diag.Checks[0].Detail
	} else if detail.Status.State == flux.StateFailed {
		diag.Headline = cmp.Or(detail.Status.Message, "Reconciliation failed.")
	}

	return diag
}

func (s *Store) walkDependsOnBlockers(ctx context.Context, k flux.Kind, deps []flux.Dependency, visited map[string]bool, diag *Diagnosis) {
	for _, dep := range deps {
		key := dep.Namespace + "/" + dep.Name
		if visited[key] {
			diag.Severity = "error"
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    "Circular dependency detected",
				Detail:   fmt.Sprintf("Dependency cycle involves %s %s.", k.GVK.Kind, key),
				Hint:     "Break the spec.dependsOn loop so Flux can reconcile.",
			})
			continue
		}
		if !dep.Found {
			diag.Severity = "error"
			diag.CausalChain = append(diag.CausalChain, ChainStep{
				KindID: k.ID, Kind: k.GVK.Kind, Namespace: dep.Namespace, Name: dep.Name,
				Relation: "dependsOn", State: flux.StateFailed, Message: "Dependency not found",
			})
			diag.Checks = append(diag.Checks, DiagnosticCheck{
				Severity: "error",
				Title:    fmt.Sprintf("Blocked by missing dependency %s", key),
				Detail:   fmt.Sprintf("spec.dependsOn references %s %s which does not exist.", k.GVK.Kind, key),
				Hint:     "Create the missing object or remove it from spec.dependsOn.",
			})
			continue
		}
		if dep.OK() {
			continue
		}
		visited[key] = true
		// Recurse deeper first so deepest root cause appears first in CausalChain.
		if sub, err := s.Get(ctx, k, dep.Namespace, dep.Name); err == nil {
			_ = s.ResolveDependencies(ctx, k, &sub)
			s.walkDependsOnBlockers(ctx, k, sub.DependsOn, visited, diag)
		}
		diag.Severity = "error"
		diag.CausalChain = append(diag.CausalChain, ChainStep{
			KindID: k.ID, Kind: k.GVK.Kind, Namespace: dep.Namespace, Name: dep.Name,
			Relation: "dependsOn", State: dep.Status.State, Message: dep.Status.Message, Found: true,
		})
		diag.Checks = append(diag.Checks, DiagnosticCheck{
			Severity: "error",
			Title:    fmt.Sprintf("Blocked by dependsOn %s (%s)", key, dep.Status.State),
			Detail:   cmp.Or(dep.Status.Message, "Dependency is not Ready."),
			Hint:     fmt.Sprintf("Fix %s %s first; this object will reconcile automatically once it is Ready.", k.GVK.Kind, key),
		})
	}
}

func (s *Store) checkConfigMapExists(ctx context.Context, namespace, name, field string, optional bool, diag *Diagnosis) {
	if s.clientset == nil || optional || name == "" {
		return
	}
	_, err := s.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		diag.Severity = "error"
		diag.Checks = append(diag.Checks, DiagnosticCheck{
			Severity: "error",
			Title:    fmt.Sprintf("Missing ConfigMap %s/%s", namespace, name),
			Detail:   fmt.Sprintf("Referenced by %s (optional=false) but not found.", field),
			Hint:     "Create the ConfigMap or mark substituteFrom entry as optional: true.",
		})
	}
}

func (s *Store) checkSecretExists(ctx context.Context, namespace, name, field string, diag *Diagnosis) {
	if s.clientset == nil || name == "" {
		return
	}
	_, err := s.clientset.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		diag.Severity = "error"
		diag.Checks = append(diag.Checks, DiagnosticCheck{
			Severity: "error",
			Title:    fmt.Sprintf("Missing Secret %s/%s", namespace, name),
			Detail:   fmt.Sprintf("Referenced by %s but not found in namespace %s.", field, namespace),
			Hint:     "Ensure the Secret exists in the same namespace and has the expected credentials/keys.",
		})
	}
}

func hintForMessage(msg string) string {
	l := strings.ToLower(msg)
	switch {
	case strings.Contains(l, "unauthorized") || strings.Contains(l, "401") || strings.Contains(l, "authentication required") || strings.Contains(l, "denied"):
		return "Authentication failed: check OCI/Git secretRef credentials, imagePullSecrets, or OIDC/workload-identity trust policy."
	case strings.Contains(l, "no matches for kind") || strings.Contains(l, "crd"):
		return "CRD ordering issue: ensure the CRD-installing Kustomization/HelmRelease is listed in spec.dependsOn."
	case strings.Contains(l, "sops") || strings.Contains(l, "decrypt") || strings.Contains(l, "age"):
		return "Decryption error: verify spec.decryption.secretRef contains the right Age/PGP private key or KMS IAM permissions."
	case strings.Contains(l, "immutable") || strings.Contains(l, "field is immutable"):
		return "Kubernetes rejected an immutable field update. Enable force: true or recreate the target resource."
	case strings.Contains(l, "dial tcp") || strings.Contains(l, "i/o timeout") || strings.Contains(l, "no such host"):
		return "Network/DNS failure: check egress NetworkPolicies, proxy settings, or registry/Git hostname reachability."
	case strings.Contains(l, "not found") && strings.Contains(l, "version"):
		return "SemVer/tag mismatch: verify the requested SemVer range or tag actually exists in the OCI/Helm repository."
	case strings.Contains(l, "context deadline exceeded") || strings.Contains(l, "timed out"):
		return "Timed out waiting for readiness: inspect Managed Objects & Pod logs below for CrashLoopBackOff, ImagePullBackOff, or failing probes."
	case strings.Contains(l, "forbidden"):
		return "RBAC denied: verify spec.serviceAccountName has permission to apply all resources in the target namespace."
	default:
		return "Inspect Events, logs, and Managed Objects below for the underlying error."
	}
}

func buildCLICommands(k flux.Kind, namespace, name string) []CLICommand {
	var cmds []CLICommand
	switch k.ID {
	case "kustomizations":
		cmds = append(cmds,
			CLICommand{Label: "Reconcile with source", Command: fmt.Sprintf("flux reconcile kustomization %s -n %s --with-source", name, namespace)},
			CLICommand{Label: "Diff against cluster", Command: fmt.Sprintf("flux diff kustomization %s -n %s --path .", name, namespace)},
			CLICommand{Label: "Tree of managed objects", Command: fmt.Sprintf("flux tree kustomization %s -n %s", name, namespace)},
			CLICommand{Label: "Tail flux logs", Command: fmt.Sprintf("flux logs --kind=Kustomization --name=%s -n %s", name, namespace)},
		)
	case "helmreleases":
		cmds = append(cmds,
			CLICommand{Label: "Reconcile with source", Command: fmt.Sprintf("flux reconcile helmrelease %s -n %s --with-source", name, namespace)},
			CLICommand{Label: "Force & reset release", Command: fmt.Sprintf("flux reconcile helmrelease %s -n %s --force --reset", name, namespace)},
			CLICommand{Label: "Tail flux logs", Command: fmt.Sprintf("flux logs --kind=HelmRelease --name=%s -n %s", name, namespace)},
		)
	case "ocirepositories":
		cmds = append(cmds,
			CLICommand{Label: "Reconcile OCI source", Command: fmt.Sprintf("flux reconcile source oci %s -n %s", name, namespace)},
			CLICommand{Label: "Inspect OCI source", Command: fmt.Sprintf("flux get sources oci %s -n %s", name, namespace)},
		)
	case "gitrepositories":
		cmds = append(cmds,
			CLICommand{Label: "Reconcile Git source", Command: fmt.Sprintf("flux reconcile source git %s -n %s", name, namespace)},
		)
	case "helmrepositories":
		cmds = append(cmds,
			CLICommand{Label: "Reconcile Helm repo", Command: fmt.Sprintf("flux reconcile source helm %s -n %s", name, namespace)},
		)
	default:
		cmds = append(cmds,
			CLICommand{Label: "Describe object", Command: fmt.Sprintf("kubectl describe %s %s -n %s", strings.ToLower(k.GVK.Kind), name, namespace)},
		)
	}
	return cmds
}

// specChangePending reports whether the controller has yet to act on the
// latest spec. Flux leaves status.observedGeneration at -1 when the first
// reconciliation fails, and a Ready condition observing the current
// generation shows the change was handled either way, so neither is pending.
func specChangePending(d flux.Detail) bool {
	if d.Status.State == flux.StateStatic || d.ObservedGeneration < 0 || d.ObservedGeneration >= d.Generation {
		return false
	}
	for _, c := range d.Conditions {
		if c.Type == "Ready" && c.ObservedGeneration >= d.Generation {
			return false
		}
	}
	return true
}

// maxDiagnosedWorkloads bounds the API calls a diagnosis makes.
const maxDiagnosedWorkloads = 10

// workloadRef names a Deployment, StatefulSet or DaemonSet.
type workloadRef struct{ kind, ns, name string }

// managedWorkloads returns, up to limit, the Deployments, StatefulSets and
// DaemonSets an object manages: those in its inventory and, for a
// HelmRelease, those labelled as belonging to it (an install that failed
// before recording an inventory leaves only the labels).
func (s *Store) managedWorkloads(ctx context.Context, obj client.Object, detail flux.Detail, limit int) []workloadRef {
	if s.clientset == nil {
		return nil
	}
	seen := map[workloadRef]bool{}
	var refs []workloadRef
	add := func(r workloadRef) {
		if !seen[r] && len(refs) < limit {
			seen[r] = true
			refs = append(refs, r)
		}
	}
	for _, g := range detail.Inventory {
		for _, e := range g.Entries {
			if e.Group == "apps" && (e.Kind == "Deployment" || e.Kind == "StatefulSet" || e.Kind == "DaemonSet") {
				add(workloadRef{e.Kind, e.Namespace, e.Name})
			}
		}
	}
	if hr, ok := obj.(*helmv2.HelmRelease); ok {
		ns := cmp.Or(hr.Spec.TargetNamespace, hr.Namespace)
		sel := metav1.ListOptions{LabelSelector: "helm.toolkit.fluxcd.io/name=" + hr.Name + ",helm.toolkit.fluxcd.io/namespace=" + hr.Namespace}
		if l, err := s.clientset.AppsV1().Deployments(ns).List(ctx, sel); err == nil {
			for _, d := range l.Items {
				add(workloadRef{"Deployment", d.Namespace, d.Name})
			}
		}
		if l, err := s.clientset.AppsV1().StatefulSets(ns).List(ctx, sel); err == nil {
			for _, d := range l.Items {
				add(workloadRef{"StatefulSet", d.Namespace, d.Name})
			}
		}
		if l, err := s.clientset.AppsV1().DaemonSets(ns).List(ctx, sel); err == nil {
			for _, d := range l.Items {
				add(workloadRef{"DaemonSet", d.Namespace, d.Name})
			}
		}
	}
	return refs
}

// workloadProblems inspects the pods of the Deployments, StatefulSets and
// DaemonSets an object manages: those in its inventory and, for a
// HelmRelease whose install failed before recording one, those labelled as
// belonging to it.
func (s *Store) workloadProblems(ctx context.Context, obj client.Object, detail flux.Detail) []DiagnosticCheck {
	if s.clientset == nil || s.WatchErr() != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, healthProbeTimeout)
	defer cancel()
	refs := s.managedWorkloads(ctx, obj, detail, maxDiagnosedWorkloads)

	var checks []DiagnosticCheck
	reported := map[string]bool{} // one finding per workload and reason
	for _, r := range refs {
		wd, err := s.WorkloadPods(ctx, r.kind, r.ns, r.name)
		if err != nil {
			continue
		}
		for _, p := range wd.Pods {
			for _, c := range p.Containers {
				hint, bad := podProblemHints[c.Reason]
				key := r.kind + "/" + r.ns + "/" + r.name + "/" + c.Reason
				if !bad || reported[key] {
					continue
				}
				reported[key] = true
				checks = append(checks, DiagnosticCheck{
					Severity: "error",
					Title:    fmt.Sprintf("%s %s/%s: pod %s is %s", r.kind, r.ns, r.name, p.Name, c.Reason),
					Detail:   cmp.Or(c.Message, fmt.Sprintf("Container %s (%s).", c.Name, c.Image)),
					Hint:     hint,
				})
			}
		}
	}
	return checks
}

// podProblemHints are the container states that explain a failing rollout.
var podProblemHints = map[string]string{
	"ImagePullBackOff":           "The image cannot be pulled: check the image name and tag, and imagePullSecrets for private registries.",
	"ErrImagePull":               "The image cannot be pulled: check the image name and tag, and imagePullSecrets for private registries.",
	"InvalidImageName":           "The image reference is malformed: check the image name and tag in the values or manifests.",
	"CrashLoopBackOff":           "The container keeps exiting: open the workload's previous pod logs to see why.",
	"OOMKilled":                  "The container ran out of memory: raise its memory limit or reduce its usage.",
	"CreateContainerConfigError": "A ConfigMap, Secret or key the container references is missing.",
	"CreateContainerError":       "The container could not be created: check its command, volumes and security context.",
	"RunContainerError":          "The container failed to start: check its command and entrypoint.",
}
