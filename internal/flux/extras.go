package flux

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Category groups Flux kinds in the UI navigation and layout.
type Category string

const (
	CategoryDelivery      Category = "delivery"
	CategorySources       Category = "sources"
	CategoryAutomation    Category = "automation"
	CategoryNotifications Category = "notifications"
	CategoryOperator      Category = "operator"
)

// extraKinds defines Flux ecosystem CRDs beyond the 7 core source/kustomize/helm
// kinds. They are handled as unstructured objects so the UI works cleanly across
// Flux v2.6-v2.8+ and Flux Operator without tight Go API version coupling.
var extraKinds = []Kind{
	{
		ID:               "imagerepositories",
		Title:            "ImageRepositories",
		Category:         CategoryAutomation,
		Optional:         true,
		Unstructured:     true,
		Controller:       "image-reflector-controller",
		GVK:              schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageRepository"},
		FallbackVersions: []string{"v1beta2"},
		Columns:          []string{"Image", "Tags", "Last scan"},
		newObject:        unstructuredObject(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageRepository"}),
		newList:          unstructuredList(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageRepositoryList"}),
		describe:         describeUnstructured(describeImageRepository),
	},
	{
		ID:               "imagepolicies",
		Title:            "ImagePolicies",
		Category:         CategoryAutomation,
		Optional:         true,
		Unstructured:     true,
		Controller:       "image-reflector-controller",
		GVK:              schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImagePolicy"},
		FallbackVersions: []string{"v1beta2"},
		Columns:          []string{"Repository", "Policy", "Latest image"},
		newObject:        unstructuredObject(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImagePolicy"}),
		newList:          unstructuredList(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImagePolicyList"}),
		describe:         describeUnstructured(describeImagePolicy),
	},
	{
		ID:               "imageupdateautomations",
		Title:            "ImageUpdateAutomations",
		Category:         CategoryAutomation,
		Optional:         true,
		Unstructured:     true,
		Controller:       "image-automation-controller",
		GVK:              schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageUpdateAutomation"},
		FallbackVersions: []string{"v1beta2"},
		Columns:          []string{"Source", "Branch", "Last push"},
		newObject:        unstructuredObject(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageUpdateAutomation"}),
		newList:          unstructuredList(schema.GroupVersionKind{Group: "image.toolkit.fluxcd.io", Version: "v1", Kind: "ImageUpdateAutomationList"}),
		describe:         describeUnstructured(describeImageUpdateAutomation),
	},
	{
		ID:               "providers",
		Title:            "Providers",
		Category:         CategoryNotifications,
		Optional:         true,
		Unstructured:     true,
		Controller:       "notification-controller",
		GVK:              schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "Provider"},
		FallbackVersions: []string{"v1"},
		Columns:          []string{"Type", "Channel", "Address"},
		newObject:        unstructuredObject(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "Provider"}),
		newList:          unstructuredList(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "ProviderList"}),
		describe:         describeUnstructured(describeProvider),
	},
	{
		ID:               "alerts",
		Title:            "Alerts",
		Category:         CategoryNotifications,
		Optional:         true,
		Unstructured:     true,
		Controller:       "notification-controller",
		GVK:              schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "Alert"},
		FallbackVersions: []string{"v1"},
		Columns:          []string{"Provider", "Severity", "Event sources"},
		newObject:        unstructuredObject(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "Alert"}),
		newList:          unstructuredList(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1beta3", Kind: "AlertList"}),
		describe:         describeUnstructured(describeAlert),
	},
	{
		ID:               "receivers",
		Title:            "Receivers",
		Category:         CategoryNotifications,
		Optional:         true,
		Unstructured:     true,
		Controller:       "notification-controller",
		GVK:              schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1", Kind: "Receiver"},
		FallbackVersions: []string{"v1beta3"},
		Columns:          []string{"Type", "Webhook path", "Resources"},
		newObject:        unstructuredObject(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1", Kind: "Receiver"}),
		newList:          unstructuredList(schema.GroupVersionKind{Group: "notification.toolkit.fluxcd.io", Version: "v1", Kind: "ReceiverList"}),
		describe:         describeUnstructured(describeReceiver),
	},
	{
		ID:           "fluxinstances",
		Title:        "FluxInstances",
		Category:     CategoryOperator,
		Optional:     true,
		Unstructured: true,
		Controller:   "flux-operator",
		GVK:          schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "FluxInstance"},
		Columns:      []string{"Version", "Distribution", "Sync"},
		newObject:    unstructuredObject(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "FluxInstance"}),
		newList:      unstructuredList(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "FluxInstanceList"}),
		describe:     describeUnstructured(describeFluxInstance),
	},
	{
		ID:           "resourcesets",
		Title:        "ResourceSets",
		Category:     CategoryOperator,
		Optional:     true,
		Unstructured: true,
		Controller:   "flux-operator",
		GVK:          schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "ResourceSet"},
		Columns:      []string{"Inputs", "Schedule", "Objects"},
		newObject:    unstructuredObject(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "ResourceSet"}),
		newList:      unstructuredList(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "ResourceSetList"}),
		describe:     describeUnstructured(describeResourceSet),
	},
	{
		ID:           "resourcesetinputproviders",
		Title:        "ResourceSetInputProviders",
		Category:     CategoryOperator,
		Optional:     true,
		Unstructured: true,
		Controller:   "flux-operator",
		GVK:          schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "ResourceSetInputProvider"},
		Columns:      []string{"Type", "URL", "Exported"},
		newObject:    unstructuredObject(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "ResourceSetInputProvider"}),
		newList:      unstructuredList(schema.GroupVersionKind{Group: "fluxcd.controlplane.io", Version: "v1", Kind: "ResourceSetInputProviderList"}),
		describe:     describeUnstructured(describeResourceSetInputProvider),
	},
}

func unstructuredObject(gvk schema.GroupVersionKind) func() client.Object {
	return func() client.Object {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(gvk)
		return u
	}
}

func unstructuredList(gvk schema.GroupVersionKind) func() client.ObjectList {
	return func() client.ObjectList {
		u := &unstructured.UnstructuredList{}
		u.SetGroupVersionKind(gvk)
		return u
	}
}

func describeUnstructured(fn func(*unstructured.Unstructured) Detail) func(client.Object) Detail {
	return func(obj client.Object) Detail {
		return fn(obj.(*unstructured.Unstructured))
	}
}

func nestedString(u *unstructured.Unstructured, path ...string) string {
	v, _, _ := unstructured.NestedString(u.Object, path...)
	return v
}

func nestedBool(u *unstructured.Unstructured, path ...string) bool {
	v, _, _ := unstructured.NestedBool(u.Object, path...)
	return v
}

func nestedInt64(u *unstructured.Unstructured, path ...string) int64 {
	v, _, _ := unstructured.NestedInt64(u.Object, path...)
	return v
}

func nestedSliceLen(u *unstructured.Unstructured, path ...string) int {
	v, _, _ := unstructured.NestedSlice(u.Object, path...)
	return len(v)
}

func unstructuredConditions(u *unstructured.Unstructured) []metav1.Condition {
	raw, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	out := make([]metav1.Condition, 0, len(raw))
	for _, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var t time.Time
		if ts, ok := m["lastTransitionTime"].(string); ok {
			t, _ = time.Parse(time.RFC3339, ts)
		}
		c := metav1.Condition{
			Type:               strVal(m["type"]),
			Status:             metav1.ConditionStatus(strVal(m["status"])),
			Reason:             strVal(m["reason"]),
			Message:            strVal(m["message"]),
			LastTransitionTime: metav1.NewTime(t),
		}
		out = append(out, c)
	}
	return out
}

func strVal(v any) string {
	s, _ := v.(string)
	return s
}

func baseUnstructuredDetail(u *unstructured.Unstructured) Detail {
	suspended := nestedBool(u, "spec", "suspend")
	obsGen := nestedInt64(u, "status", "observedGeneration")
	conds := unstructuredConditions(u)
	lastHandled := nestedString(u, "status", "lastHandledReconcileAt")
	return newDetail(u, suspended, obsGen, conds, lastHandled)
}

func describeImageRepository(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	image := nestedString(u, "spec", "image")
	tagCount := nestedInt64(u, "status", "lastScanResult", "tagCount")
	scanTime := nestedString(u, "status", "lastScanResult", "scanTime")
	tagsText := "—"
	if tagCount > 0 {
		tagsText = fmt.Sprintf("%d tags", tagCount)
	}
	d.Revision = nestedString(u, "status", "lastScanResult", "latestTags", "0")
	if tags, _, _ := unstructured.NestedStringSlice(u.Object, "status", "lastScanResult", "latestTags"); len(tags) > 0 {
		d.Revision = tags[0]
	}
	d.Cells = []Cell{{Text: image, Mono: true}, {Text: tagsText}, {Text: shortRFC3339(scanTime)}}
	var f fields
	f.addMono("Image", image)
	f.add("Provider", nestedString(u, "spec", "provider"))
	f.add("Interval", nestedString(u, "spec", "interval"))
	f.add("Tag count", tagsText)
	f.add("Last scan", scanTime)
	d.Fields = f
	return d
}

func describeImagePolicy(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	repoName := nestedString(u, "spec", "imageRepositoryRef", "name")
	repoNS := cmp.Or(nestedString(u, "spec", "imageRepositoryRef", "namespace"), u.GetNamespace())
	repo := sourceRef("ImageRepository", repoName, repoNS, u.GetNamespace())
	policy := formatImagePolicy(u)
	latest := cmp.Or(
		nestedString(u, "status", "latestRef", "name")+":"+nestedString(u, "status", "latestRef", "tag"),
		nestedString(u, "status", "latestImage"),
	)
	if latest == ":" {
		latest = ""
	}
	d.Revision = cmp.Or(nestedString(u, "status", "latestRef", "tag"), latest)
	d.Cells = []Cell{{Text: repo}, {Text: policy, Mono: true}, {Text: latest, Mono: true}}
	var f fields
	f.add("ImageRepository", repo)
	f.addMono("Policy", policy)
	f.addMono("Latest image", latest)
	f.addMono("Latest digest", nestedString(u, "status", "latestRef", "digest"))
	d.Fields = f
	return d
}

func formatImagePolicy(u *unstructured.Unstructured) string {
	if r := nestedString(u, "spec", "policy", "semver", "range"); r != "" {
		return "semver " + r
	}
	if o := nestedString(u, "spec", "policy", "numerical", "order"); o != "" {
		return "numerical (" + o + ")"
	}
	if o := nestedString(u, "spec", "policy", "alphabetical", "order"); o != "" {
		return "alphabetical (" + o + ")"
	}
	return "—"
}

func describeImageUpdateAutomation(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	srcKind := nestedString(u, "spec", "sourceRef", "kind")
	srcName := nestedString(u, "spec", "sourceRef", "name")
	src := sourceRef(srcKind, srcName, "", u.GetNamespace())
	branch := cmp.Or(nestedString(u, "spec", "git", "push", "branch"), nestedString(u, "spec", "git", "checkout", "ref", "branch"))
	lastPush := nestedString(u, "status", "lastPushCommit")
	d.Revision = lastPush
	d.Cells = []Cell{{Text: src}, {Text: branch, Mono: true}, {Text: shortRFC3339(nestedString(u, "status", "lastPushTime"))}}
	var f fields
	f.add("Source", src)
	f.addMono("Branch", branch)
	f.addMono("Update path", nestedString(u, "spec", "update", "path"))
	f.addMono("Last push commit", lastPush)
	f.add("Last push time", nestedString(u, "status", "lastPushTime"))
	f.add("Interval", nestedString(u, "spec", "interval"))
	d.Fields = f
	return d
}

func describeProvider(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	typ := nestedString(u, "spec", "type")
	channel := nestedString(u, "spec", "channel")
	addr := nestedString(u, "spec", "address")
	if len(d.Conditions) == 0 && !nestedBool(u, "spec", "suspend") {
		d.Status = Status{State: StateStatic, Message: "Notification provider configured."}
	}
	d.Cells = []Cell{{Text: typ}, {Text: channel}, {Text: addr}}
	var f fields
	f.add("Type", typ)
	f.add("Channel", channel)
	f.add("Address", addr)
	f.add("Secret", nestedString(u, "spec", "secretRef", "name"))
	d.Fields = f
	return d
}

func describeAlert(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	provider := nestedString(u, "spec", "providerRef", "name")
	severity := cmp.Or(nestedString(u, "spec", "eventSeverity"), "info")
	srcCount := nestedSliceLen(u, "spec", "eventSources")
	if len(d.Conditions) == 0 && !nestedBool(u, "spec", "suspend") {
		d.Status = Status{State: StateStatic, Message: "Alert rule active."}
	}
	d.Cells = []Cell{{Text: provider}, {Text: severity}, {Text: fmt.Sprintf("%d sources", srcCount)}}
	var f fields
	f.add("Provider", provider)
	f.add("Severity", severity)
	f.add("Summary", nestedString(u, "spec", "summary"))
	f.add("Event sources", fmt.Sprintf("%d", srcCount))
	d.Fields = f
	return d
}

func describeReceiver(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	typ := nestedString(u, "spec", "type")
	webhook := nestedString(u, "status", "webhookPath")
	resCount := nestedSliceLen(u, "spec", "resources")
	d.Cells = []Cell{{Text: typ}, {Text: webhook, Mono: true}, {Text: fmt.Sprintf("%d resources", resCount)}}
	var f fields
	f.add("Type", typ)
	f.addMono("Webhook path", webhook)
	f.add("Secret", nestedString(u, "spec", "secretRef", "name"))
	f.add("Resources", fmt.Sprintf("%d", resCount))
	d.Fields = f
	return d
}

func describeFluxInstance(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	ver := cmp.Or(nestedString(u, "status", "lastAppliedRevision"), nestedString(u, "spec", "distribution", "version"))
	dist := nestedString(u, "spec", "distribution", "registry")
	syncURL := nestedString(u, "spec", "sync", "url")
	d.Revision = ver
	d.Cells = []Cell{{Text: ver, Mono: true}, {Text: dist}, {Text: syncURL}}
	var f fields
	f.addMono("Distribution version", ver)
	f.add("Registry", dist)
	f.add("Sync kind", nestedString(u, "spec", "sync", "kind"))
	f.add("Sync URL", syncURL)
	f.addMono("Sync path", nestedString(u, "spec", "sync", "path"))
	d.Fields = f
	return d
}

func describeResourceSet(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	inCount := nestedSliceLen(u, "spec", "inputs") + nestedSliceLen(u, "spec", "inputsFrom")
	invCount := nestedSliceLen(u, "status", "inventory", "entries")
	schedule := "—"
	if raw, _, _ := unstructured.NestedSlice(u.Object, "spec", "schedule"); len(raw) > 0 {
		if m, ok := raw[0].(map[string]any); ok {
			schedule = cmp.Or(strVal(m["cron"]), "scheduled")
		}
	}
	d.Revision = nestedString(u, "status", "lastAppliedRevision")
	d.Cells = []Cell{
		{Text: fmt.Sprintf("%d inputs", inCount)},
		{Text: schedule, Mono: true},
		{Text: fmt.Sprintf("%d objects", invCount)},
	}
	var f fields
	f.add("Inputs", fmt.Sprintf("%d", inCount))
	f.addMono("Schedule", schedule)
	f.add("Managed objects", fmt.Sprintf("%d", invCount))
	f.addMono("Last applied revision", d.Revision)
	d.Fields = f
	return d
}

func describeResourceSetInputProvider(u *unstructured.Unstructured) Detail {
	d := baseUnstructuredDetail(u)
	typ := nestedString(u, "spec", "type")
	url := nestedString(u, "spec", "url")
	exported := nestedSliceLen(u, "status", "exportedInputs")
	d.Revision = nestedString(u, "status", "lastExportedRevision")
	d.Cells = []Cell{{Text: typ}, {Text: url}, {Text: fmt.Sprintf("%d inputs", exported)}}
	var f fields
	f.add("Type", typ)
	f.add("URL", url)
	f.add("Exported inputs", fmt.Sprintf("%d", exported))
	f.addMono("Last exported revision", d.Revision)
	d.Fields = f
	return d
}

func shortRFC3339(s string) string {
	if s == "" {
		return "—"
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return s
	}
	return t.UTC().Format("01-02 15:04")
}

// KindsByCategory returns all Kinds matching any of the given categories.
func KindsByCategory(cats ...Category) []Kind {
	want := make(map[Category]bool, len(cats))
	for _, c := range cats {
		want[c] = true
	}
	var out []Kind
	for _, k := range Kinds {
		if want[k.Category] {
			out = append(out, k)
		}
	}
	return out
}

// ExtractSemVer extracts a SemVer-like string from a Flux revision or tag
// (e.g. "6.15.0@sha256:abc" -> "6.15.0", "v1.4.2+sha" -> "v1.4.2").
func ExtractSemVer(rev string) string {
	rev = strings.TrimSpace(rev)
	if rev == "" {
		return ""
	}
	if head, _, ok := strings.Cut(rev, "@"); ok {
		rev = head
	}
	if head, _, ok := strings.Cut(rev, "+"); ok {
		rev = head
	}
	return rev
}
