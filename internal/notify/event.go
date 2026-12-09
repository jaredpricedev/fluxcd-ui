// Package notify sends notifications about what happens in the fleet
// (freezes, promotions, approvals, failing objects, ...) to Slack, Microsoft
// Teams, generic JSON webhooks and Flux's notification-controller.
package notify

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// Event types.
const (
	TypeFreeze             = "freeze"
	TypeUnfreeze           = "unfreeze"
	TypePromotion          = "promotion"
	TypePromotionFailed    = "promotion-failed"
	TypeRequest            = "request" // a promotion request was created
	TypeApproval           = "approval"
	TypeRejection          = "rejection"
	TypeAutoPromotion      = "auto-promotion"
	TypeVerificationPassed = "verification-passed"
	TypeVerificationFailed = "verification-failed"
	TypeRollback           = "rollback"
	TypeDiagnosis          = "diagnosis" // an object started failing
	TypeRecovered          = "recovered" // a failing object is ready again
)

// Types lists every event type.
var Types = []string{
	TypeFreeze, TypeUnfreeze, TypePromotion, TypePromotionFailed, TypeRequest,
	TypeApproval, TypeRejection, TypeAutoPromotion, TypeVerificationPassed,
	TypeVerificationFailed, TypeRollback, TypeDiagnosis, TypeRecovered,
}

// Severities.
const (
	SeverityInfo    = "info"
	SeverityWarning = "warning"
	SeverityError   = "error"
)

// Event is one notification. Only Type and Title are required: Severity
// defaults to the type's (see DefaultSeverity) and Time to when it was
// queued. Kind, Namespace and Name name the Flux object it is about, if any;
// only such events are forwarded to Flux's notification-controller.
type Event struct {
	Type     string `json:"type"`
	Severity string `json:"severity"` // info, warning or error
	Title    string `json:"title"`
	Text     string `json:"text,omitempty"`

	Cluster string `json:"cluster,omitempty"`
	Tier    string `json:"tier,omitempty"`

	Kind      string `json:"kind,omitempty"` // e.g. HelmRelease
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name,omitempty"`

	Version string `json:"version,omitempty"`
	By      string `json:"by,omitempty"`
	// Link deep-links into the UI. A path ("/promotions", or one built by
	// ObjectLink) is made absolute with the Notifier's PublicURL, and
	// dropped when no PublicURL is configured.
	Link   string            `json:"link,omitempty"`
	Fields map[string]string `json:"fields,omitempty"`
	Time   time.Time         `json:"time,omitzero"`
}

// HasObject reports whether the event names a Flux object.
func (e Event) HasObject() bool {
	return e.Kind != "" && e.Namespace != "" && e.Name != ""
}

// Object returns "Kind namespace/name", or "" when no object is named.
func (e Event) Object() string {
	if !e.HasObject() {
		return ""
	}
	return e.Kind + " " + e.Namespace + "/" + e.Name
}

// DefaultSeverity returns the severity of events of type t that do not set one.
func DefaultSeverity(t string) string {
	switch t {
	case TypePromotionFailed, TypeVerificationFailed, TypeDiagnosis:
		return SeverityError
	case TypeFreeze, TypeRejection, TypeRollback:
		return SeverityWarning
	default:
		return SeverityInfo
	}
}

// success reports whether events of type t report something that went well,
// which sinks show in green.
func success(t string) bool {
	switch t {
	case TypePromotion, TypeAutoPromotion, TypeApproval, TypeVerificationPassed, TypeRecovered, TypeUnfreeze:
		return true
	}
	return false
}

// ParseTypes validates a list of event types. An empty list means all types.
func ParseTypes(types []string) (map[string]bool, error) {
	allowed := map[string]bool{}
	for _, t := range types {
		t = strings.ToLower(strings.TrimSpace(t))
		switch {
		case t == "":
			continue
		case t == "all", t == "*":
			for _, tt := range Types {
				allowed[tt] = true
			}
		case slices.Contains(Types, t):
			allowed[t] = true
		default:
			return nil, fmt.Errorf("unknown notification event type %q (want one of %s)", t, strings.Join(Types, ", "))
		}
	}
	if len(allowed) == 0 {
		for _, t := range Types {
			allowed[t] = true
		}
	}
	return allowed, nil
}

// ObjectLink returns the UI path that opens the drawer of a Flux object on a
// cluster. kind is either the kind ("HelmRelease") or its UI ID
// ("helmreleases"). Use it as Event.Link.
func ObjectLink(cluster, kind, namespace, name string) string {
	id := kindID(kind)
	if id == "" || namespace == "" || name == "" {
		return clusterLink("/", cluster)
	}
	q := "inspect=" + id + "/" + url.QueryEscape(namespace) + "/" + url.QueryEscape(name)
	if cluster != "" {
		q = "cluster=" + url.QueryEscape(cluster) + "&" + q
	}
	return "/?" + q
}

// ClusterLink returns the UI path of a cluster's overview.
func ClusterLink(cluster string) string { return clusterLink("/", cluster) }

// PromotionsLink is the UI path of the promotions page (matrix and requests).
const PromotionsLink = "/promotions"

func clusterLink(path, cluster string) string {
	if cluster == "" {
		return path
	}
	return path + "?cluster=" + url.QueryEscape(cluster)
}

// kindID resolves a kind name or ID to the UI's kind ID.
func kindID(kind string) string {
	if k, ok := flux.KindByID(kind); ok {
		return k.ID
	}
	for _, k := range flux.Kinds {
		if strings.EqualFold(k.GVK.Kind, kind) {
			return k.ID
		}
	}
	return ""
}

// apiVersion returns the API version of a Flux kind, for events forwarded to
// the notification-controller.
func apiVersion(kind string) string {
	switch kind {
	case "HelmRelease":
		return "helm.toolkit.fluxcd.io/v2"
	case "OCIRepository":
		return "source.toolkit.fluxcd.io/v1"
	case "Kustomization":
		return "kustomize.toolkit.fluxcd.io/v1"
	}
	for _, k := range flux.Kinds {
		if k.GVK.Kind == kind {
			return k.GVK.GroupVersion().String()
		}
	}
	return ""
}

// facts lists the labeled values of an event shown by chat sinks.
func facts(e Event) [][2]string {
	var out [][2]string
	if e.Cluster != "" {
		c := e.Cluster
		if e.Tier != "" && e.Tier != e.Cluster {
			c += " (" + e.Tier + ")"
		}
		out = append(out, [2]string{"Cluster", c})
	}
	if o := e.Object(); o != "" {
		out = append(out, [2]string{"Object", o})
	}
	if e.Version != "" {
		out = append(out, [2]string{"Version", e.Version})
	}
	if e.By != "" {
		out = append(out, [2]string{"By", e.By})
	}
	keys := make([]string, 0, len(e.Fields))
	for k := range e.Fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if v := e.Fields[k]; v != "" {
			out = append(out, [2]string{k, v})
		}
	}
	return out
}

// truncate cuts s to at most n runes.
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}
