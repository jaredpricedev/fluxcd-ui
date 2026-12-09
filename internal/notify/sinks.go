package notify

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"strings"
)

// style is how chat sinks render an event's severity.
type style struct {
	emoji      string // Slack shortcode
	symbol     string // Unicode, for Teams
	slackColor string
	teamsColor string // Adaptive Card TextBlock color
}

func styleOf(e Event) style {
	s := style{":information_source:", "ℹ️", "#1d9bd1", "Accent"}
	switch {
	case e.Severity == SeverityError:
		s = style{":rotating_light:", "🚨", "#e01e5a", "Attention"}
	case e.Severity == SeverityWarning:
		s = style{":warning:", "⚠️", "#ecb22e", "Warning"}
	case success(e.Type):
		s = style{":white_check_mark:", "✅", "#2eb67d", "Good"}
	}
	switch e.Type {
	case TypeFreeze:
		s.emoji, s.symbol = ":snowflake:", "❄️"
	case TypeUnfreeze:
		s.emoji, s.symbol = ":sunny:", "☀️"
	}
	return s
}

// --- Slack ---

// SlackSink posts to a Slack incoming webhook.
type SlackSink struct {
	url    string
	client *http.Client
}

// NewSlackSink returns a sink posting to the Slack incoming webhook url.
func NewSlackSink(url string) (*SlackSink, error) {
	if err := checkURL("Slack webhook", url); err != nil {
		return nil, err
	}
	return &SlackSink{url: url, client: defaultClient}, nil
}

// Name implements Sink.
func (s *SlackSink) Name() string { return "slack" }

// Send implements Sink.
func (s *SlackSink) Send(ctx context.Context, e Event) error {
	body, err := marshal(slackPayload(e))
	if err != nil {
		return permanentError{err}
	}
	return postJSON(ctx, s.client, s.url, nil, body)
}

type slackText struct {
	Type string `json:"type"` // mrkdwn or plain_text
	Text string `json:"text"`
}

type slackBlock struct {
	Type     string         `json:"type"`
	Text     *slackText     `json:"text,omitempty"`
	Fields   []slackText    `json:"fields,omitempty"`
	Elements []slackElement `json:"elements,omitempty"`
}

type slackElement struct {
	Type string `json:"type"`
	Text any    `json:"text,omitempty"` // string in context blocks, slackText in buttons
	URL  string `json:"url,omitempty"`
}

type slackAttachment struct {
	Color    string       `json:"color"`
	Fallback string       `json:"fallback"`
	Blocks   []slackBlock `json:"blocks"`
}

type slackMessage struct {
	Text        string            `json:"text"`
	Attachments []slackAttachment `json:"attachments"`
}

// slackEscape escapes the characters Slack's mrkdwn gives a meaning to.
func slackEscape(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(s)
}

func slackPayload(e Event) slackMessage {
	st := styleOf(e)
	headline := st.emoji + " " + e.Title
	main := "*" + slackEscape(truncate(headline, 300)) + "*"
	if e.Text != "" {
		main += "\n" + slackEscape(truncate(e.Text, 2500))
	}
	blocks := []slackBlock{{Type: "section", Text: &slackText{"mrkdwn", main}}}

	if fs := facts(e); len(fs) > 0 {
		b := slackBlock{Type: "section"}
		for _, f := range fs[:min(len(fs), 10)] {
			b.Fields = append(b.Fields, slackText{"mrkdwn", "*" + slackEscape(f[0]) + "*\n" + slackEscape(truncate(f[1], 1900))})
		}
		blocks = append(blocks, b)
	}

	ctx := "fluxcd-ui · " + e.Type
	if !e.Time.IsZero() {
		ctx += " · <!date^" + strconv.FormatInt(e.Time.Unix(), 10) + "^{date_short_pretty} {time}|" + e.Time.UTC().Format("2006-01-02 15:04 UTC") + ">"
	}
	blocks = append(blocks, slackBlock{Type: "context", Elements: []slackElement{{Type: "mrkdwn", Text: ctx}}})

	if e.Link != "" {
		blocks = append(blocks, slackBlock{Type: "actions", Elements: []slackElement{{
			Type: "button", Text: slackText{"plain_text", "Open in fluxcd-ui"}, URL: e.Link,
		}}})
	}
	return slackMessage{
		Text: headline,
		Attachments: []slackAttachment{{
			Color: st.slackColor, Fallback: headline, Blocks: blocks,
		}},
	}
}

// --- Microsoft Teams ---

// TeamsSink posts an Adaptive Card to a Microsoft Teams Workflows (Power
// Automate) webhook. Legacy Office 365 connector webhooks accept the same
// payload.
type TeamsSink struct {
	url    string
	client *http.Client
}

// NewTeamsSink returns a sink posting to the Teams webhook url.
func NewTeamsSink(url string) (*TeamsSink, error) {
	if err := checkURL("Teams webhook", url); err != nil {
		return nil, err
	}
	return &TeamsSink{url: url, client: defaultClient}, nil
}

// Name implements Sink.
func (s *TeamsSink) Name() string { return "teams" }

// Send implements Sink.
func (s *TeamsSink) Send(ctx context.Context, e Event) error {
	body, err := marshal(teamsPayload(e))
	if err != nil {
		return permanentError{err}
	}
	return postJSON(ctx, s.client, s.url, nil, body)
}

type teamsMessage struct {
	Type        string            `json:"type"`
	Attachments []teamsAttachment `json:"attachments"`
}

type teamsAttachment struct {
	ContentType string    `json:"contentType"`
	ContentURL  *string   `json:"contentUrl"`
	Content     teamsCard `json:"content"`
}

type teamsCard struct {
	Schema  string            `json:"$schema"`
	Type    string            `json:"type"`
	Version string            `json:"version"`
	MSTeams map[string]string `json:"msteams,omitempty"`
	Body    []map[string]any  `json:"body"`
	Actions []map[string]any  `json:"actions,omitempty"`
}

func teamsPayload(e Event) teamsMessage {
	st := styleOf(e)
	body := []map[string]any{{
		"type": "TextBlock", "text": st.symbol + " " + truncate(e.Title, 300),
		"weight": "Bolder", "size": "Medium", "color": st.teamsColor, "wrap": true,
	}}
	if e.Text != "" {
		body = append(body, map[string]any{"type": "TextBlock", "text": truncate(e.Text, 2500), "wrap": true})
	}
	if fs := facts(e); len(fs) > 0 {
		list := make([]map[string]string, 0, len(fs))
		for _, f := range fs {
			list = append(list, map[string]string{"title": f[0], "value": truncate(f[1], 1000)})
		}
		body = append(body, map[string]any{"type": "FactSet", "facts": list})
	}
	footer := "fluxcd-ui · " + e.Type
	if !e.Time.IsZero() {
		footer += " · " + e.Time.UTC().Format("2006-01-02 15:04 UTC")
	}
	body = append(body, map[string]any{"type": "TextBlock", "text": footer, "isSubtle": true, "size": "Small", "wrap": true})

	card := teamsCard{
		Schema:  "http://adaptivecards.io/schemas/adaptive-card.json",
		Type:    "AdaptiveCard",
		Version: "1.4",
		MSTeams: map[string]string{"width": "Full"},
		Body:    body,
	}
	if e.Link != "" {
		card.Actions = []map[string]any{{"type": "Action.OpenUrl", "title": "Open in fluxcd-ui", "url": e.Link}}
	}
	return teamsMessage{
		Type: "message",
		Attachments: []teamsAttachment{{
			ContentType: "application/vnd.microsoft.card.adaptive",
			Content:     card,
		}},
	}
}

// --- Generic webhook ---

// WebhookSink POSTs each event as JSON, with an optional bearer token.
type WebhookSink struct {
	url    string
	token  string
	client *http.Client
}

// NewWebhookSink returns a sink posting events as JSON to url.
func NewWebhookSink(url, token string) (*WebhookSink, error) {
	if err := checkURL("webhook", url); err != nil {
		return nil, err
	}
	return &WebhookSink{url: url, token: token, client: defaultClient}, nil
}

// Name implements Sink.
func (s *WebhookSink) Name() string { return "webhook" }

// WebhookPayload is the JSON body of the generic webhook: the event, and
// "source": "fluxcd-ui".
type WebhookPayload struct {
	Source string `json:"source"`
	Event
}

// Send implements Sink.
func (s *WebhookSink) Send(ctx context.Context, e Event) error {
	body, err := marshal(WebhookPayload{Source: "fluxcd-ui", Event: e})
	if err != nil {
		return permanentError{err}
	}
	var h http.Header
	if s.token != "" {
		h = http.Header{"Authorization": {"Bearer " + s.token}}
	}
	return postJSON(ctx, s.client, s.url, h, body)
}

// --- Flux notification-controller ---

// FluxSink forwards events about Flux objects to the event receiver of
// Flux's notification-controller, so that existing Alerts and Providers
// route them. Events naming no object are skipped.
type FluxSink struct {
	url      string
	instance string
	client   *http.Client
}

// DefaultFluxURL is the in-cluster address of the notification-controller's
// event receiver.
const DefaultFluxURL = "http://notification-controller.flux-system.svc.cluster.local./"

// NewFluxSink returns a sink posting to the notification-controller's event
// receiver at url. instance names this fluxcd-ui (reportingInstance); it
// defaults to the host name.
func NewFluxSink(url, instance string) (*FluxSink, error) {
	if err := checkURL("Flux notification-controller", url); err != nil {
		return nil, err
	}
	if instance == "" {
		instance, _ = os.Hostname()
	}
	return &FluxSink{url: url, instance: instance, client: defaultClient}, nil
}

// Name implements Sink.
func (s *FluxSink) Name() string { return "flux" }

// FluxObjectReference is the involvedObject of a Flux event.
type FluxObjectReference struct {
	Kind       string `json:"kind"`
	Namespace  string `json:"namespace"`
	Name       string `json:"name"`
	APIVersion string `json:"apiVersion,omitempty"`
}

// FluxEvent has the JSON shape of github.com/fluxcd/pkg/apis/event/v1beta1
// Event, which the notification-controller's receiver accepts.
type FluxEvent struct {
	InvolvedObject      FluxObjectReference `json:"involvedObject"`
	Severity            string              `json:"severity"` // info or error
	Timestamp           string              `json:"timestamp"`
	Message             string              `json:"message"`
	Reason              string              `json:"reason"`
	Metadata            map[string]string   `json:"metadata,omitempty"`
	ReportingController string              `json:"reportingController"`
	ReportingInstance   string              `json:"reportingInstance,omitempty"`
}

// fluxReasons are the event reasons per type, in Flux's CamelCase style.
var fluxReasons = map[string]string{
	TypeFreeze:             "Frozen",
	TypeUnfreeze:           "Unfrozen",
	TypePromotion:          "PromotionSucceeded",
	TypePromotionFailed:    "PromotionFailed",
	TypeRequest:            "PromotionRequested",
	TypeApproval:           "PromotionApproved",
	TypeRejection:          "PromotionRejected",
	TypeAutoPromotion:      "AutoPromotionSucceeded",
	TypeVerificationPassed: "VerificationSucceeded",
	TypeVerificationFailed: "VerificationFailed",
	TypeRollback:           "RollbackSucceeded",
	TypeDiagnosis:          "FailureDetected",
	TypeRecovered:          "Recovered",
}

func fluxPayload(e Event, instance string) FluxEvent {
	apiVer := apiVersion(e.Kind)
	// The notification-controller keeps only the metadata keys prefixed
	// with the involved object's API group, and strips that prefix.
	prefix := ""
	if group, _, ok := strings.Cut(apiVer, "/"); ok {
		prefix = group + "/"
	}
	meta := map[string]string{}
	set := func(k, v string) {
		if v != "" {
			meta[prefix+k] = v
		}
	}
	set("type", e.Type)
	set("cluster", e.Cluster)
	set("tier", e.Tier)
	set("version", e.Version)
	set("by", e.By)
	set("link", e.Link)
	for k, v := range e.Fields {
		set(strings.ToLower(strings.ReplaceAll(k, " ", "-")), v)
	}
	sev := "info"
	if e.Severity == SeverityError {
		sev = "error"
	}
	msg := e.Title
	if e.Text != "" {
		msg += "\n" + e.Text
	}
	reason := fluxReasons[e.Type]
	if reason == "" {
		reason = "Notification"
	}
	return FluxEvent{
		InvolvedObject: FluxObjectReference{
			Kind: e.Kind, Namespace: e.Namespace, Name: e.Name, APIVersion: apiVer,
		},
		Severity:            sev,
		Timestamp:           e.Time.UTC().Format("2006-01-02T15:04:05Z"),
		Message:             truncate(msg, 4000),
		Reason:              reason,
		Metadata:            meta,
		ReportingController: "fluxcd-ui",
		ReportingInstance:   instance,
	}
}

// Send implements Sink.
func (s *FluxSink) Send(ctx context.Context, e Event) error {
	if !e.HasObject() {
		return nil
	}
	body, err := marshal(fluxPayload(e, s.instance))
	if err != nil {
		return permanentError{err}
	}
	return postJSON(ctx, s.client, s.url, nil, body)
}
