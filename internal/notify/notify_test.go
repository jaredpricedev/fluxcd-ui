package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recorder is an httptest server recording the requests it receives.
type recorder struct {
	*httptest.Server
	mu     sync.Mutex
	bodies [][]byte
	auth   []string
	status atomic.Int32 // answer; 0 means 200
}

func newRecorder(t *testing.T) *recorder {
	t.Helper()
	rec := &recorder{}
	rec.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec.mu.Lock()
		rec.bodies = append(rec.bodies, body)
		rec.auth = append(rec.auth, r.Header.Get("Authorization"))
		rec.mu.Unlock()
		if s := rec.status.Load(); s != 0 {
			w.WriteHeader(int(s))
			_, _ = w.Write([]byte("nope"))
		}
	}))
	t.Cleanup(rec.Close)
	return rec
}

func (r *recorder) requests() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.bodies...)
}

func testEvent() Event {
	return Event{
		Type:    TypePromotion,
		Title:   "Promoted HelmRelease apps/payments-api 1.5.0 to prod",
		Text:    "1.4.0 -> 1.5.0 via cluster-patch <fast>",
		Cluster: "prod", Tier: "prod",
		Kind: "HelmRelease", Namespace: "apps", Name: "payments-api",
		Version: "1.5.0",
		By:      "jared",
		Link:    ObjectLink("prod", "HelmRelease", "apps", "payments-api"),
		Fields:  map[string]string{"Mode": "cluster-patch"},
		Time:    time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC),
	}
}

// send delivers ev through a Notifier with the given sink and waits for it.
func send(t *testing.T, sink Sink, opts Options, evs ...Event) {
	t.Helper()
	opts.Sinks = []Sink{sink}
	opts.Backoff = time.Millisecond
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}
	n, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range evs {
		n.Notify(ev)
	}
	n.Close(t.Context())
}

func decode(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("invalid JSON %s: %v", b, err)
	}
	return m
}

func TestSlackPayload(t *testing.T) {
	rec := newRecorder(t)
	sink, err := NewSlackSink(rec.URL + "/services/T000/B000/secret")
	if err != nil {
		t.Fatal(err)
	}
	send(t, sink, Options{PublicURL: "https://flux.example.com/"}, testEvent())

	reqs := rec.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	var msg slackMessage
	if err := json.Unmarshal(reqs[0], &msg); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(msg.Text, "Promoted HelmRelease apps/payments-api") || !strings.HasPrefix(msg.Text, ":white_check_mark:") {
		t.Errorf("text = %q", msg.Text)
	}
	if len(msg.Attachments) != 1 || msg.Attachments[0].Color != "#2eb67d" {
		t.Fatalf("attachments = %+v", msg.Attachments)
	}
	raw := string(reqs[0])
	for _, want := range []string{
		`"type":"section"`, `"type":"context"`, `"type":"actions"`, `"type":"button"`,
		`"url":"https://flux.example.com/?cluster=prod&inspect=helmreleases/apps/payments-api"`,
		`*Cluster*\nprod`, `*Version*\n1.5.0`, `*Mode*\ncluster-patch`,
		`&lt;fast&gt;`, // mrkdwn is escaped
	} {
		if !strings.Contains(raw, want) {
			t.Errorf("payload lacks %s:\n%s", want, raw)
		}
	}
}

func TestSlackSeverityStyle(t *testing.T) {
	ev := testEvent()
	ev.Type, ev.Severity = TypeDiagnosis, ""
	ev.Severity = DefaultSeverity(ev.Type)
	msg := slackPayload(ev)
	if msg.Attachments[0].Color != "#e01e5a" || !strings.HasPrefix(msg.Text, ":rotating_light:") {
		t.Errorf("error style: color %s text %q", msg.Attachments[0].Color, msg.Text)
	}
	ev.Link = ""
	for _, b := range slackPayload(ev).Attachments[0].Blocks {
		if b.Type == "actions" {
			t.Error("a button without link")
		}
	}
}

func TestTeamsPayload(t *testing.T) {
	rec := newRecorder(t)
	sink, err := NewTeamsSink(rec.URL + "/workflows/abc?sig=secret")
	if err != nil {
		t.Fatal(err)
	}
	ev := testEvent()
	ev.Type = TypeFreeze
	send(t, sink, Options{PublicURL: "https://flux.example.com"}, ev)

	reqs := rec.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	m := decode(t, reqs[0])
	if m["type"] != "message" {
		t.Errorf("type = %v", m["type"])
	}
	att := m["attachments"].([]any)[0].(map[string]any)
	if att["contentType"] != "application/vnd.microsoft.card.adaptive" {
		t.Errorf("contentType = %v", att["contentType"])
	}
	card := att["content"].(map[string]any)
	if card["type"] != "AdaptiveCard" || card["version"] != "1.4" {
		t.Errorf("card = %v %v", card["type"], card["version"])
	}
	body := card["body"].([]any)
	title := body[0].(map[string]any)
	if title["color"] != "Warning" || !strings.Contains(title["text"].(string), "Promoted HelmRelease") {
		t.Errorf("title block = %v", title)
	}
	var factSet map[string]any
	for _, b := range body {
		if bm := b.(map[string]any); bm["type"] == "FactSet" {
			factSet = bm
		}
	}
	if factSet == nil || !strings.Contains(string(reqs[0]), `{"title":"Object","value":"HelmRelease apps/payments-api"}`) {
		t.Errorf("no FactSet with the object: %s", reqs[0])
	}
	action := card["actions"].([]any)[0].(map[string]any)
	if action["type"] != "Action.OpenUrl" || action["url"] != "https://flux.example.com/?cluster=prod&inspect=helmreleases/apps/payments-api" {
		t.Errorf("action = %v", action)
	}
}

func TestWebhookPayload(t *testing.T) {
	rec := newRecorder(t)
	sink, err := NewWebhookSink(rec.URL, "s3cret")
	if err != nil {
		t.Fatal(err)
	}
	send(t, sink, Options{}, testEvent())

	reqs := rec.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	if rec.auth[0] != "Bearer s3cret" {
		t.Errorf("Authorization = %q", rec.auth[0])
	}
	var got WebhookPayload
	if err := json.Unmarshal(reqs[0], &got); err != nil {
		t.Fatal(err)
	}
	want := testEvent()
	if got.Source != "fluxcd-ui" || got.Type != want.Type || got.Severity != SeverityInfo ||
		got.Name != want.Name || got.Cluster != "prod" || got.By != "jared" || got.Fields["Mode"] != "cluster-patch" ||
		!got.Time.Equal(want.Time) {
		t.Errorf("payload = %+v", got)
	}
	// Without a public URL, a relative link is useless and dropped.
	if got.Link != "" {
		t.Errorf("link = %q, want none", got.Link)
	}
}

func TestFluxPayload(t *testing.T) {
	rec := newRecorder(t)
	sink, err := NewFluxSink(rec.URL+"/", "fluxcd-ui-0")
	if err != nil {
		t.Fatal(err)
	}
	failed := testEvent()
	failed.Type = TypePromotionFailed
	noObject := Event{Type: TypeFreeze, Title: "Froze prod", Cluster: "prod"}
	kustomization := Event{Type: TypeDiagnosis, Title: "failing", Kind: "Kustomization", Namespace: "flux-system", Name: "apps"}
	send(t, sink, Options{PublicURL: "https://flux.example.com"}, failed, noObject, kustomization)

	reqs := rec.requests()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2 (the event without object is skipped)", len(reqs))
	}
	var ev FluxEvent
	if err := json.Unmarshal(reqs[0], &ev); err != nil {
		t.Fatal(err)
	}
	if ev.InvolvedObject != (FluxObjectReference{Kind: "HelmRelease", Namespace: "apps", Name: "payments-api", APIVersion: "helm.toolkit.fluxcd.io/v2"}) {
		t.Errorf("involvedObject = %+v", ev.InvolvedObject)
	}
	if ev.Severity != "error" || ev.Reason != "PromotionFailed" || ev.ReportingController != "fluxcd-ui" ||
		ev.ReportingInstance != "fluxcd-ui-0" || ev.Timestamp != "2026-12-09T10:00:00Z" {
		t.Errorf("event = %+v", ev)
	}
	if !strings.HasPrefix(ev.Message, failed.Title) {
		t.Errorf("message = %q", ev.Message)
	}
	for k, v := range map[string]string{
		"helm.toolkit.fluxcd.io/cluster": "prod",
		"helm.toolkit.fluxcd.io/version": "1.5.0",
		"helm.toolkit.fluxcd.io/by":      "jared",
		"helm.toolkit.fluxcd.io/link":    "https://flux.example.com/?cluster=prod&inspect=helmreleases/apps/payments-api",
	} {
		if ev.Metadata[k] != v {
			t.Errorf("metadata[%s] = %q, want %q", k, ev.Metadata[k], v)
		}
	}
	var ks FluxEvent
	_ = json.Unmarshal(reqs[1], &ks)
	if ks.InvolvedObject.APIVersion != "kustomize.toolkit.fluxcd.io/v1" || ks.Severity != "error" {
		t.Errorf("kustomization event = %+v", ks)
	}
	if apiVersion("OCIRepository") != "source.toolkit.fluxcd.io/v1" {
		t.Errorf("OCIRepository apiVersion = %s", apiVersion("OCIRepository"))
	}
}

func TestTypeFilter(t *testing.T) {
	rec := newRecorder(t)
	sink, _ := NewWebhookSink(rec.URL, "")
	freeze := Event{Type: TypeFreeze, Title: "Froze prod"}
	promo := testEvent()
	send(t, sink, Options{Events: []string{"promotion", " rollback "}}, freeze, promo)
	reqs := rec.requests()
	if len(reqs) != 1 || decode(t, reqs[0])["type"] != TypePromotion {
		t.Errorf("got %d requests, want only the promotion", len(reqs))
	}

	if _, err := New(Options{Events: []string{"promotion", "bogus"}}); err == nil {
		t.Error("an unknown event type was accepted")
	}
	all, _ := ParseTypes(nil)
	if len(all) != len(Types) {
		t.Errorf("empty filter allows %d types, want all %d", len(all), len(Types))
	}
}

func TestNilNotifier(t *testing.T) {
	var n *Notifier
	n.Notify(testEvent())
	n.Close(t.Context())
	if n.Wants(TypePromotion) || n.Sinks() != nil {
		t.Error("a nil Notifier wants events")
	}
	n, err := New(Options{})
	if err != nil || n != nil {
		t.Fatalf("New without sinks = %v, %v; want nil, nil", n, err)
	}
	// A Watcher of a nil Notifier returns at once.
	done := make(chan struct{})
	go func() {
		newWatcher(&fakeFleet{}, nil, WatcherOptions{}).Run(t.Context())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Watcher.Run of a nil Notifier did not return")
	}
}

func TestRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer srv.Close()
	sink, _ := NewWebhookSink(srv.URL, "")
	send(t, sink, Options{}, testEvent())
	if calls.Load() != 3 {
		t.Errorf("got %d attempts, want 3", calls.Load())
	}

	// A client error is not retried.
	rec := newRecorder(t)
	rec.status.Store(http.StatusNotFound)
	sink, _ = NewWebhookSink(rec.URL, "")
	send(t, sink, Options{}, testEvent())
	if n := len(rec.requests()); n != 1 {
		t.Errorf("got %d attempts after a 404, want 1", n)
	}
}

func TestNoSecretsInLogs(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	rec := newRecorder(t)
	rec.status.Store(http.StatusInternalServerError)
	slack, _ := NewSlackSink(rec.URL + "/services/T0/B0/hush-slack")
	hook, _ := NewWebhookSink(rec.URL+"/hook?token=hush-query", "hush-token")
	// A closed port: the request itself fails.
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	teams, _ := NewTeamsSink(deadURL + "/workflows/hush-teams?sig=hush-sig")

	n, err := New(Options{Sinks: []Sink{slack, hook, teams}, Backoff: time.Millisecond, Log: log})
	if err != nil {
		t.Fatal(err)
	}
	n.Notify(testEvent())
	n.Close(t.Context())

	out := buf.String()
	if !strings.Contains(out, "delivering notification failed") {
		t.Fatalf("failures were not logged:\n%s", out)
	}
	if strings.Contains(out, "hush") {
		t.Errorf("a webhook secret was logged:\n%s", out)
	}
	if _, err := NewSlackSink("::not a url hush"); err == nil || strings.Contains(err.Error(), "hush") {
		t.Errorf("invalid URL error = %v", err)
	}
}

// blockingSink blocks until released.
type blockingSink struct {
	release chan struct{}
	sent    atomic.Int32
}

func (s *blockingSink) Name() string { return "blocking" }
func (s *blockingSink) Send(ctx context.Context, _ Event) error {
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	s.sent.Add(1)
	return nil
}

func TestNotifyDoesNotBlock(t *testing.T) {
	var buf bytes.Buffer
	sink := &blockingSink{release: make(chan struct{})}
	n, err := New(Options{Sinks: []Sink{sink}, QueueSize: 2, Log: slog.New(slog.NewTextHandler(&buf, nil))})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for range 20 {
		n.Notify(testEvent())
	}
	if time.Since(start) > time.Second {
		t.Error("Notify blocked on a full queue")
	}
	close(sink.release)
	n.Close(t.Context())
	if got := sink.sent.Load(); got < 2 || got > 3 {
		t.Errorf("delivered %d events, want the queued 2 (+1 in flight)", got)
	}
	if !strings.Contains(buf.String(), "dropping event") {
		t.Error("dropped events were not logged")
	}
	n.Notify(testEvent()) // after Close: ignored, no panic
}

func TestObjectLink(t *testing.T) {
	for _, tc := range []struct{ cluster, kind, want string }{
		{"staging", "Kustomization", "/?cluster=staging&inspect=kustomizations/flux-system/apps"},
		{"", "kustomizations", "/?inspect=kustomizations/flux-system/apps"},
		{"dev", "Nope", "/?cluster=dev"},
	} {
		if got := ObjectLink(tc.cluster, tc.kind, "flux-system", "apps"); got != tc.want {
			t.Errorf("ObjectLink(%q, %q) = %q, want %q", tc.cluster, tc.kind, got, tc.want)
		}
	}
}
