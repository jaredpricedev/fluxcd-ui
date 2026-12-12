// Package web serves the HTML UI: full pages, htmx fragments and the SSE
// stream that drives live updates.
package web

import (
	"bytes"
	"cmp"
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/fluxcd/pkg/apis/meta"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/jaredpricedev/fluxcd-ui/internal/artifact"
	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/diff"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/notify"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

//go:embed templates static
var assets embed.FS

const contentSecurityPolicy = "default-src 'self'; img-src 'self'; style-src 'self'; script-src 'self'; " +
	"connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"

// Backend provides the Flux objects to display and acts on them.
type Backend interface {
	State(kindID string) store.KindState
	Ready() bool
	List(ctx context.Context, k flux.Kind) ([]flux.Row, error)
	Get(ctx context.Context, k flux.Kind, namespace, name string) (flux.Detail, error)
	SetSuspended(ctx context.Context, k flux.Kind, namespace, name string, suspend bool) error
	ReconcilePlan(ctx context.Context, k flux.Kind, namespace, name string, withSource bool) ([]store.ObjectRef, error)
	RequestReconcile(ctx context.Context, refs []store.ObjectRef) error
	Related(ctx context.Context, k flux.Kind, namespace, name string) []store.ObjectRef
	Events(ctx context.Context, refs ...store.ObjectRef) []store.Event
	ControllerLogs(ctx context.Context, k flux.Kind, namespace, name string) ([]store.LogLine, error)
	ManagedHealth(ctx context.Context, entries []flux.InventoryEntry) map[string]store.ObjectHealth
	DiffKustomization(ctx context.Context, namespace, name string) (*diff.Result, error)
	ArtifactFiles(ctx context.Context, k flux.Kind, namespace, name string) (*meta.Artifact, []artifact.File, error)
	ArtifactFile(ctx context.Context, k flux.Kind, namespace, name, path string) (*artifact.Content, error)
	HelmReleaseContent(ctx context.Context, namespace, name string) (*store.ReleaseContent, error)
	ObjectYAML(ctx context.Context, k flux.Kind, namespace, name string) (string, error)
	ResolveDependencies(ctx context.Context, k flux.Kind, d *flux.Detail) error
}

// Options configures a Server.
type Options struct {
	Demo    bool
	Version string
	// Actions enables suspend, resume and reconcile.
	Actions bool
	// UserHeader names a request header carrying the user name set by an
	// authenticating proxy. When set, actions require it and are logged with it.
	UserHeader string
	// GroupsHeader names a request header carrying the user's groups, split
	// on GroupsSeparator (default ",").
	GroupsHeader    string
	GroupsSeparator string
	// Authorizer decides who may act. nil lets every user act.
	Authorizer authz.Authorizer
	// Logs offers the controller logs about an object in its drawer.
	Logs bool
	// ManagedStatus checks the health of the objects a Kustomization or
	// HelmRelease manages when its drawer opens.
	ManagedStatus bool
	// Diff offers to compare a Kustomization's source with the cluster.
	Diff bool
	// ArtifactBrowser offers to browse the files of a source's artifact.
	ArtifactBrowser bool
	// ReleaseContent offers the values and manifest of a HelmRelease's
	// current Helm release to users allowed to inspect it.
	ReleaseContent bool
	// YAMLView offers each object as YAML in its drawer.
	YAMLView bool
	// SignOutURL, when set, is linked next to the user's name: the
	// authenticating proxy's sign-out endpoint, which ends the session it
	// keeps (and with it, the user's groups as of signing in).
	SignOutURL string
	// OIDCEnabled switches the sign-out link to /auth/logout and trusts
	// identities injected into the request context by the OIDC middleware.
	OIDCEnabled bool
	// GroupRoles, when set, exposes the signed-in user's Keycloak role pill.
	GroupRoles *authz.GroupRoles
	// Clusters enables multi-cluster hub mode (dev/staging/prod switcher,
	// freeze windows, and cross-cluster promotions).
	Clusters *cluster.Manager
	// Audit records operator actions for the /audit view.
	Audit *audit.Log
	// OCIPromoter and GitPromoter power the /promotions workflows.
	OCIPromoter *promote.OCIPromoter
	GitPromoter *promote.GitPRPromoter
	// Release runs pipelines, gates and promotion requests. When nil, a
	// gate-less one (no pipelines, requests kept in memory) is used.
	Release *release.Service
	// Notifier, when set, sends freezes, promotions and approvals to Slack,
	// Teams, webhooks or Flux's notification-controller.
	Notifier *notify.Notifier
	// DemoPush, when set (in --demo-gate mode), simulates a kmbldr CI push on
	// tag "1.0.0" for the named app (or "all") with fresh per-cluster digests.
	DemoPush func(ctx context.Context, app string) (string, error)
	DemoApps []string
}

type cachedControllers struct {
	ctrls   []store.ControllerStatus
	fetched time.Time
}

// Server is the HTTP handler of the UI.
type Server struct {
	backend   Backend
	broker    *store.Broker
	tmpl      *template.Template
	opts      Options
	authz     authz.Authorizer
	log       *slog.Logger
	heartbeat time.Duration
	mux       *http.ServeMux
	handler   http.Handler

	ctrlMu    sync.Mutex
	ctrlCache map[string]cachedControllers
}

// New returns a Server reading objects from backend and change notifications
// from broker.
func New(backend Backend, broker *store.Broker, opts Options, log *slog.Logger) (*Server, error) {
	tmpl, err := template.New("").Funcs(templateFuncs()).ParseFS(assets, "templates/*.html")
	if err != nil {
		return nil, err
	}
	static, err := fs.Sub(assets, "static")
	if err != nil {
		return nil, err
	}

	s := &Server{
		backend:   backend,
		broker:    broker,
		tmpl:      tmpl,
		opts:      opts,
		authz:     opts.Authorizer,
		log:       log,
		heartbeat: 20 * time.Second,
		mux:       http.NewServeMux(),
	}
	if s.authz == nil {
		s.authz = authz.AllowAll{}
	}
	if s.opts.Release == nil && s.opts.Clusters != nil {
		s.opts.Release = release.NewService(nil, s.opts.Clusters,
			&release.Executor{Clusters: s.opts.Clusters, OCI: opts.OCIPromoter, Git: opts.GitPromoter},
			state.NewMemory(), opts.Audit, log)
	}
	s.mux.HandleFunc("GET /{$}", s.handleHome)
	s.mux.HandleFunc("GET /fragments/home", s.handleHomeFragment)
	s.mux.HandleFunc("GET /resources", s.handleIndex)
	s.mux.HandleFunc("GET /apps", s.handleApps)
	s.mux.HandleFunc("GET /apps/{app}", s.handleApp)
	s.mux.HandleFunc("GET /apps/{app}/activity", s.handleApp)
	s.mux.HandleFunc("GET /api/palette", s.handlePaletteAPI)
	s.mux.HandleFunc("GET /topology", s.handleTopology)
	s.mux.HandleFunc("GET /promotions", s.handlePromotions)
	s.mux.HandleFunc("GET /fragments/promotions", s.handlePromotionsFragment)
	s.mux.HandleFunc("GET /fragments/releases/inspect", s.handleReleaseInspector)
	s.mux.HandleFunc("POST /demo/push", s.handleDemoPush)
	s.mux.HandleFunc("GET /promotions/preview", s.handlePromotePreview)
	s.mux.HandleFunc("POST /promotions/execute", s.handlePromoteExecute)
	s.reviewAction("/promotions/requests/{id}/{action}", s.handleRequestAction)
	s.reviewAction("/promotions/unblock", s.handleUnblock)
	s.mux.HandleFunc("GET /compare", s.handleCompare)
	s.reviewAction("/clusters/{cluster}/freeze", s.handleClusterFreeze)
	s.reviewAction("/clusters/{cluster}/unfreeze", s.handleClusterUnfreeze)
	s.mux.HandleFunc("GET /insights", s.handleInsights)
	s.mux.HandleFunc("GET /automation", s.handleAutomation)
	s.mux.HandleFunc("GET /recovery", s.handleRecovery)
	s.mux.HandleFunc("GET /audit", s.handleAudit)
	s.mux.HandleFunc("GET /api/search", s.handleSearchAPI)
	s.mux.HandleFunc("GET /fragments/content", s.handleContent)
	s.mux.HandleFunc("GET /fragments/summary", s.handleSummary)
	s.mux.HandleFunc("GET /fragments/rows/{kind}", s.handleRows)
	s.reviewAction("/objects/bulk/{action}", s.handleBulkAction)
	s.mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}", s.handleObject)
	s.mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}/logs", s.handleLogs)
	s.mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}/inventory", s.handleInventory)
	s.mux.HandleFunc("GET /objects/kustomizations/{namespace}/{name}/diff", s.handleDiff)
	s.mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}/artifact", s.handleArtifact)
	s.mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}/artifact/file", s.handleArtifactFile)
	s.mux.HandleFunc("GET /objects/helmreleases/{namespace}/{name}/release", s.handleRelease)
	s.mux.HandleFunc("GET /objects/helmreleases/{namespace}/{name}/release-diff", s.handleReleaseDiff)
	s.mux.HandleFunc("GET /objects/{kind}/{namespace}/{name}/yaml", s.handleYAML)
	s.reviewAction("/objects/{kind}/{namespace}/{name}/{action}", s.handleAction)
	s.mux.HandleFunc("GET /workloads/{wkind}/{wns}/{wname}", s.handleWorkload)
	s.mux.HandleFunc("GET /workloads/pod-logs", s.handlePodLogs)
	s.reviewAction("/workloads/{wkind}/{wns}/{wname}/restart", s.handleWorkloadRestart)
	s.mux.HandleFunc("GET /events", s.handleEvents)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.Handle("GET /static/", s.staticHandler(static))

	// Actions are POSTs made with the session of whoever is authenticated at
	// the proxy, so reject cross-site requests (CSRF).
	s.handler = http.NewCrossOriginProtection().Handler(s.mux)
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Security-Policy", contentSecurityPolicy)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "same-origin")
	s.handler.ServeHTTP(w, r)
}

// section is one collapsible kind section of the page.
type section struct {
	Kind      flux.Kind
	State     store.KindState
	Err       error      // listing failed
	Rows      []flux.Row // rows matching the filter
	Total     int        // objects of this kind, unfiltered
	Failing   int        // failed objects matching the search and namespace filters
	Filtered  bool
	OOB       bool   // render the count badge as an out-of-band swap
	Cluster   string // active cluster name
	ClusterQS string // optional ?cluster=... suffix
	Actions   bool
}

// Open reports whether the section renders expanded: always, unless a filter
// hides all of its objects or it is an empty optional section.
func (s section) Open() bool {
	if !s.State.Installed {
		return false
	}
	if s.Filtered {
		return len(s.Rows) > 0
	}
	if s.Kind.Optional && s.Total == 0 {
		return false
	}
	return true
}

// Colspan is the number of table columns.
func (s section) Colspan() int {
	n := len(s.Kind.Columns) + 4
	if s.Actions {
		n++
	}
	return n
}

type chip struct {
	statusFilter
	Count    int
	Selected bool
}

type summary struct {
	Chips   []chip
	OOB     bool
	Cluster string
}

type attentionItem struct {
	KindTitle string
	Row       flux.Row
}

type page struct {
	navPage
	Filter      Filter
	Summary     summary
	Sections    []section
	Attention   []attentionItem
	Controllers []store.ControllerStatus
	Namespaces  []string
	Actions     bool
	ClusterQS   string
	InspectPath string // deep-linked ?inspect=kind/ns/name
}

// buildPage lists every kind once and derives sections, summary counts,
// triage attention items, and namespace options from the result.
func (s *Server) buildPage(ctx context.Context, be Backend, clusterName string, f Filter) page {
	qs := s.clusterSuffix(clusterName)
	p := page{Filter: f, Actions: s.opts.Actions, ClusterQS: qs}
	p.Version = s.opts.Version
	p.Cluster = clusterName
	p.Summary.Cluster = clusterName
	counts := map[flux.State]int{}
	total := 0
	namespaces := map[string]bool{}
	if f.Namespace != "" {
		namespaces[f.Namespace] = true // keep the selection even if it has no objects
	}

	for _, k := range flux.Kinds {
		sec, all := s.loadSectionWith(ctx, be, k, f)
		sec.Cluster = clusterName
		sec.ClusterQS = qs
		sec.Actions = s.opts.Actions
		// Hide uninstalled or empty optional ecosystem CRDs from the main overview;
		// they are always accessible on the dedicated /automation page.
		if !k.Optional || (sec.State.Installed && sec.Total > 0) {
			p.Sections = append(p.Sections, sec)
		}
		for _, r := range all {
			namespaces[r.Namespace] = true
			if f.matchText(r) {
				counts[r.Status.State]++
				total++
				if r.Status.State == flux.StateFailed && (f.Status == "" || f.Status == "failing") {
					p.Attention = append(p.Attention, attentionItem{KindTitle: k.GVK.Kind, Row: r})
				}
			}
		}
	}

	if wb, ok := be.(workloadBackend); ok {
		if ctrls, err := wb.ControllerHealth(ctx); err == nil {
			p.Controllers = ctrls
		}
	}

	for _, sf := range statusFilters {
		c := chip{statusFilter: sf, Selected: sf.Value == f.Status}
		if len(sf.States) == 0 {
			c.Count = total
		}
		for _, st := range sf.States {
			c.Count += counts[st]
		}
		p.Summary.Chips = append(p.Summary.Chips, c)
	}
	p.Namespaces = slices.Sorted(maps.Keys(namespaces))
	return p
}

// loadSectionWith returns the section of kind k under filter f, along with all
// of the kind's rows.
func (s *Server) loadSectionWith(ctx context.Context, be Backend, k flux.Kind, f Filter) (section, []flux.Row) {
	sec := section{Kind: k, State: be.State(k.ID), Filtered: f.Active(), Actions: s.opts.Actions}
	if !sec.State.Installed || !sec.State.Synced {
		return sec, nil
	}
	all, err := be.List(ctx, k)
	if err != nil {
		sec.Err = err
		return sec, nil
	}
	sec.Total = len(all)
	for _, r := range all {
		if !f.matchText(r) {
			continue
		}
		if r.Status.State == flux.StateFailed {
			sec.Failing++
		}
		if f.matchStatus(r) {
			sec.Rows = append(sec.Rows, r)
		}
	}
	return sec, all
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	be, _ := s.backendFor(r)
	clusterName := s.selectedCluster(r)
	f := parseFilter(r)
	p := s.buildPage(r.Context(), be, clusterName, f)
	p.navPage = s.buildNav(r, "resources")
	if inspect := strings.Trim(r.URL.Query().Get("inspect"), "/"); inspect != "" {
		if parts := strings.Split(inspect, "/"); len(parts) == 3 {
			if _, ok := flux.KindByID(parts[0]); ok {
				p.InspectPath = "/objects/" + inspect + s.clusterSuffix(clusterName)
			}
		}
	}
	s.render(w, http.StatusOK, "index", p)
}

// themeCookie holds the theme picked with the header toggle (set by app.js).
// Rendering it server-side avoids a flash of the wrong theme on load.
const themeCookie = "theme"

func theme(r *http.Request) string {
	c, err := r.Cookie(themeCookie)
	if err != nil || (c.Value != "light" && c.Value != "dark") {
		return ""
	}
	return c.Value
}

// handleContent serves all sections plus an out-of-band summary, for filter
// changes. The page URL follows the filter so it can be shared or reloaded.
func (s *Server) handleContent(w http.ResponseWriter, r *http.Request) {
	be, _ := s.backendFor(r)
	f := parseFilter(r)
	p := s.buildPage(r.Context(), be, s.selectedCluster(r), f)
	p.Summary.OOB = true
	w.Header().Set("Hx-Push-Url", f.URL())
	s.render(w, http.StatusOK, "content-fragment", p)
}

func (s *Server) handleSummary(w http.ResponseWriter, r *http.Request) {
	be, _ := s.backendFor(r)
	s.render(w, http.StatusOK, "summary-fragment", s.buildPage(r.Context(), be, s.selectedCluster(r), parseFilter(r)))
}

// handleRows serves one section's table body plus its count badge, for live
// updates of that kind.
func (s *Server) handleRows(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	clusterName := s.selectedCluster(r)
	sec, _ := s.loadSectionWith(r.Context(), be, k, parseFilter(r))
	sec.Cluster = clusterName
	sec.ClusterQS = s.clusterSuffix(clusterName)
	sec.Actions = s.opts.Actions && r.URL.Query().Get("view") != "automation"
	sec.OOB = true
	s.render(w, http.StatusOK, "rows", sec)
}

type drawer struct {
	Cluster   string
	ClusterQS string
	Kind      flux.Kind
	Namespace string
	Name      string
	Detail    flux.Detail
	Diagnosis *store.Diagnosis
	Events    []store.Event // about the object and its sources, newest first
	Inventory inventoryView
	Missing   bool
	Actions   bool        // actions are enabled
	Logs      bool        // controller logs are offered
	Diff      bool        // a source diff is offered
	Browse    bool        // the source artifact browser is offered
	Release   bool        // the Helm release content is offered
	YAML      bool        // the object's YAML is offered
	Can       permissions // what the current user may do on this object
	OOB       bool        // render the header as an out-of-band swap
}

// permissions are the actions offered to the current user in the drawer.
type permissions struct {
	Reconcile bool
	Suspend   bool
	Inspect   bool // read the Helm release's values and manifest
}

func (s *Server) handleObject(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	be, info := s.backendFor(r)
	clusterName := s.selectedCluster(r)
	d := drawer{
		Cluster:   clusterName,
		ClusterQS: s.clusterSuffix(clusterName),
		Kind:      k, Namespace: r.PathValue("namespace"), Name: r.PathValue("name"),
		Actions: s.opts.Actions, Logs: s.opts.Logs,
		Diff: s.opts.Diff && k.ID == "kustomizations", YAML: s.opts.YAMLView,
	}
	// ?part=body is the live refresh of an open drawer: its body, plus the
	// header out of band.
	tmpl := "drawer"
	if r.URL.Query().Get("part") == "body" {
		tmpl, d.OOB = "drawer-refresh", true
	}

	st := be.State(k.ID)
	if !st.Installed || !st.Synced {
		d.Missing = true
		s.render(w, http.StatusNotFound, tmpl, d)
		return
	}
	detail, err := be.Get(r.Context(), k, d.Namespace, d.Name)
	switch {
	case apierrors.IsNotFound(err):
		d.Missing = true
		s.render(w, http.StatusNotFound, tmpl, d)
	case err != nil:
		s.log.Error("getting object", "kind", k.ID, "namespace", d.Namespace, "name", d.Name, "err", err)
		http.Error(w, "failed to get object", http.StatusInternalServerError)
	default:
		if err := be.ResolveDependencies(r.Context(), k, &detail); err != nil {
			s.log.Warn("resolving dependencies", "kind", k.ID, "namespace", d.Namespace, "name", d.Name, "err", err)
		}
		if db, ok := be.(diagnosticBackend); ok {
			d.Diagnosis = db.Diagnose(r.Context(), k, d.Namespace, d.Name)
		}
		if detail.GateHold != "" {
			// Offer Resume on a hold no freeze-gate stage governs any more.
			if _, ok := s.gatePipeline(r.Context(), k, store.ObjectRef{Kind: k.GVK.Kind, Namespace: d.Namespace, Name: d.Name}, clusterName); !ok {
				detail.GateHold = ""
			}
		}
		d.Detail = detail
		d.Events = be.Events(r.Context(), be.Related(r.Context(), k, d.Namespace, d.Name)...)
		d.Browse = s.opts.ArtifactBrowser && detail.HasArtifact
		if detail.HasInventory && !d.OOB {
			d.Inventory = newInventoryView(objectPath(k, d.Namespace, d.Name), d.ClusterQS, detail, s.opts.ManagedStatus, nil)
		}
		ref := store.ObjectRef{Kind: k.GVK.Kind, Namespace: d.Namespace, Name: d.Name}
		authCtx := authz.WithClusterTier(r.Context(), info.Tier)
		if d.Actions {
			d.Can = s.permissionsCtx(authCtx, r, ref)
		}
		if d.Release = s.opts.ReleaseContent && k.ID == "helmreleases"; d.Release && !d.OOB {
			d.Can.Inspect = s.allowedCtx(authCtx, r, authz.VerbInspect, ref)
		}
		s.render(w, http.StatusOK, tmpl, d)
	}
}

func (s *Server) permissionsCtx(ctx context.Context, r *http.Request, ref store.ObjectRef) permissions {
	return permissions{
		Reconcile: s.allowedCtx(ctx, r, authz.VerbReconcile, ref),
		Suspend:   s.allowedCtx(ctx, r, authz.VerbSuspend, ref),
	}
}

func (s *Server) allowed(r *http.Request, verb string, ref store.ObjectRef) bool {
	return s.allowedCtx(r.Context(), r, verb, ref)
}

func (s *Server) allowedCtx(ctx context.Context, r *http.Request, verb string, ref store.ObjectRef) bool {
	id := s.identity(r)
	if s.requireUserHeader(id) {
		return false
	}
	ok, err := s.authz.Allowed(ctx, id, verb, ref, false)
	if err != nil {
		s.log.Warn("checking permissions", "verb", verb, "object", ref.String(), "user", id.User, "err", err)
	}
	return ok && err == nil
}

type toast struct {
	Message string
	Error   bool
}

// handleAction runs suspend, resume, reconcile, reconcile-with-source,
// force-reconcile, or reset on an object. It answers with a toast; the object
// itself refreshes over SSE.
func (s *Server) handleAction(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Actions are disabled (start fluxcd-ui with --enable-actions)."})
		return
	}
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated: the " + s.opts.UserHeader + " header is missing."})
		return
	}
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	be, info := s.backendFor(r)
	ref := store.ObjectRef{Kind: k.GVK.Kind, Namespace: r.PathValue("namespace"), Name: r.PathValue("name")}
	action := r.PathValue("action")
	ctx := authz.WithClusterTier(r.Context(), info.Tier)

	var (
		msg string
		err error
	)
	switch action {
	case "suspend", "resume":
		suspend := action == "suspend"
		if err = s.authorize(ctx, id, authz.VerbSuspend, ref); err == nil && !suspend {
			err = s.gateHeld(ctx, be, k, ref, info.Name)
		}
		if err == nil {
			err = be.SetSuspended(ctx, k, ref.Namespace, ref.Name, suspend)
		}
		if suspend {
			msg = "Suspended " + ref.String() + "."
		} else {
			msg = "Resumed " + ref.String() + "."
		}
	case "reconcile", "reconcile-with-source":
		var refs []store.ObjectRef
		refs, err = be.ReconcilePlan(ctx, k, ref.Namespace, ref.Name, action == "reconcile-with-source")
		for _, rr := range refs {
			if err == nil && !rr.Implied {
				err = s.authorize(ctx, id, authz.VerbReconcile, rr)
			}
		}
		if err == nil {
			err = be.RequestReconcile(ctx, refs)
		}
		names := make([]string, len(refs))
		for i, rr := range refs {
			names[i] = rr.String()
		}
		msg = "Reconciliation requested: " + strings.Join(names, " → ") + "."
	case "force-reconcile":
		if rb, ok := be.(rescueActionsBackend); !ok {
			err = errors.New("force reconcile not supported")
		} else if err = s.authorize(ctx, id, authz.VerbReconcile, ref); err == nil {
			err = rb.ForceReconcile(ctx, k, ref.Namespace, ref.Name)
		}
		msg = "Force reconciliation requested: " + ref.String() + "."
	case "reset":
		if k.ID != "helmreleases" {
			http.NotFound(w, r)
			return
		}
		if rb, ok := be.(rescueActionsBackend); !ok {
			err = errors.New("reset not supported")
		} else if err = s.authorize(ctx, id, authz.VerbReconcile, ref); err == nil {
			err = rb.ResetHelmRelease(ctx, ref.Namespace, ref.Name)
		}
		msg = "Helm release reset requested: " + ref.String() + "."
	default:
		http.NotFound(w, r)
		return
	}

	log := s.log.With("action", action, "cluster", info.Name, "kind", ref.Kind, "namespace", ref.Namespace, "name", ref.Name, "user", id.User, "groups", id.Groups)
	if err != nil {
		log.Warn("action failed", "err", err)
		st := audit.StatusError
		if errors.As(err, &deniedError{}) || errors.As(err, &gateHeldError{}) {
			st = audit.StatusDenied
		}
		s.recordAudit(r, info.Name, action, ref.String(), "", st, err)
		s.render(w, actionErrorStatus(err), "toast", toast{Error: true, Message: "Could not " + strings.ReplaceAll(action, "-", " ") + " " + ref.String() + ": " + err.Error()})
		return
	}
	log.Info("action performed")
	s.recordAudit(r, info.Name, action, ref.String(), msg, audit.StatusOK, nil)
	s.render(w, http.StatusOK, "toast", toast{Message: msg})
}

// deniedError reports an action the authorizer refused.
type deniedError struct {
	user, verb string
	ref        store.ObjectRef
}

func (e deniedError) Error() string {
	return fmt.Sprintf("%s is not allowed to %s %s (needs the %q verb on %s)", cmp.Or(e.user, "anonymous"), e.verb, e.ref, e.verb, e.ref.GroupResource())
}

// gateHeldError refuses to resume a source a freeze gate holds (or is
// releasing for one fetch): the gate would hold it again, after letting
// through a build its backup may not have proven.
type gateHeldError struct{ pipeline string }

func (e gateHeldError) Error() string {
	if e.pipeline == "" {
		return "held by a freeze gate: use Release gate on Releases"
	}
	return "held by the freeze gate of pipeline " + e.pipeline + ": use Release gate on Releases"
}

// gateHeld returns a gateHeldError when a freeze gate holds the object in
// clusterName (or is releasing it for one fetch).
func (s *Server) gateHeld(ctx context.Context, be Backend, k flux.Kind, ref store.ObjectRef, clusterName string) error {
	if k.ID != "ocirepositories" {
		return nil
	}
	d, err := be.Get(ctx, k, ref.Namespace, ref.Name)
	if err != nil {
		return err
	}
	if d.GateHold == "" {
		return nil
	}
	pipeline, ok := s.gatePipeline(ctx, k, ref, clusterName)
	if !ok {
		return nil
	}
	return gateHeldError{pipeline: cmp.Or(d.GatePipeline, pipeline)}
}

// gatePipeline names the pipeline whose freeze-gate stage governs the
// object in clusterName. A hold no such stage governs any more (its
// pipeline was removed, or no longer matches it) is left behind: nothing
// releases or re-holds it, so resuming it by hand is how it is freed.
func (s *Server) gatePipeline(ctx context.Context, k flux.Kind, ref store.ObjectRef, clusterName string) (string, bool) {
	if s.opts.Release == nil {
		return "", false
	}
	sr, ok := s.opts.Release.StageOf(ctx, k.ID, k.GVK.Kind, ref.Namespace, ref.Name, clusterName)
	if !ok || sr.Stage().Mode != release.ModeFreezeGate {
		return "", false
	}
	return sr.Pipeline.Name, true
}

// authorize checks, bypassing any cache, that id may apply verb to ref.
func (s *Server) authorize(ctx context.Context, id authz.Identity, verb string, ref store.ObjectRef) error {
	ok, err := s.authz.Allowed(ctx, id, verb, ref, true)
	switch {
	case err != nil:
		return fmt.Errorf("checking permissions: %w", err)
	case !ok:
		return deniedError{user: id.User, verb: verb, ref: ref}
	}
	return nil
}

func actionErrorStatus(err error) int {
	switch {
	case errors.As(err, &deniedError{}), apierrors.IsForbidden(err):
		return http.StatusForbidden
	case apierrors.IsNotFound(err):
		return http.StatusNotFound
	case errors.As(err, &gateHeldError{}), errors.Is(err, store.ErrSuspended), errors.Is(err, store.ErrNotReconciled), apierrors.IsConflict(err):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

// identity returns the verified user and groups from OIDC context (when
// enabled) or from headers set by an authenticating proxy.
func (s *Server) identity(r *http.Request) authz.Identity {
	if id, ok := authz.IdentityFromContext(r.Context()); ok && id.User != "" {
		return id
	}
	id := authz.Identity{User: s.user(r)}
	if s.opts.GroupsHeader == "" {
		return id
	}
	sep := cmp.Or(s.opts.GroupsSeparator, ",")
	for _, v := range r.Header.Values(s.opts.GroupsHeader) {
		for g := range strings.SplitSeq(v, sep) {
			if g = strings.TrimSpace(g); g != "" {
				id.Groups = append(id.Groups, g)
			}
		}
	}
	return id
}

// user returns the authenticated user name set by OIDC or the proxy.
func (s *Server) user(r *http.Request) string {
	if id, ok := authz.IdentityFromContext(r.Context()); ok && id.User != "" {
		return id.User
	}
	if s.opts.UserHeader == "" {
		return ""
	}
	return strings.TrimSpace(r.Header.Get(s.opts.UserHeader))
}

type logsView struct {
	Kind  flux.Kind
	Lines []store.LogLine
	Level string
	Query string
	Total int
	Err   error
	Now   time.Time
}

// handleLogs serves the controller log lines about an object, on demand:
// reading them means fetching the controller pods' recent logs.
func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok || !s.opts.Logs {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	level := r.URL.Query().Get("level")
	query := r.URL.Query().Get("q")
	v := logsView{Kind: k, Level: level, Query: query, Now: time.Now()}
	lines, err := be.ControllerLogs(r.Context(), k, r.PathValue("namespace"), r.PathValue("name"))
	v.Err = err
	if err != nil {
		s.log.Warn("reading controller logs", "kind", k.ID, "namespace", r.PathValue("namespace"), "name", r.PathValue("name"), "err", err)
	} else {
		v.Total = len(lines)
		v.Lines = store.FilterLogLines(lines, level, query)
	}
	s.render(w, http.StatusOK, "logs", v)
}

// handleInventory serves the managed objects section with each object's
// health, which the drawer loads once it is open.
func (s *Server) handleInventory(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok || !s.opts.ManagedStatus {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	clusterQS := s.clusterSuffix(s.selectedCluster(r))
	namespace, name := r.PathValue("namespace"), r.PathValue("name")
	detail, err := be.Get(r.Context(), k, namespace, name)
	switch {
	case apierrors.IsNotFound(err):
		http.NotFound(w, r)
		return
	case err != nil:
		s.log.Error("getting object", "kind", k.ID, "namespace", namespace, "name", name, "err", err)
		http.Error(w, "failed to get object", http.StatusInternalServerError)
		return
	}
	if detail.RemoteTarget != "" {
		s.render(w, http.StatusOK, "inventory", newInventoryView(objectPath(k, namespace, name), clusterQS, detail, false, nil))
		return
	}
	var entries []flux.InventoryEntry
	for _, g := range detail.Inventory {
		entries = append(entries, g.Entries...)
	}
	health := be.ManagedHealth(r.Context(), entries)
	s.render(w, http.StatusOK, "inventory", newInventoryView(objectPath(k, namespace, name), clusterQS, detail, true, health))
}

type diffView struct {
	Result *diff.Result
	Err    error
}

// handleDiff serves the diff of a Kustomization's source with the cluster,
// on demand: it downloads and builds the source.
func (s *Server) handleDiff(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Diff {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	ns, name := r.PathValue("namespace"), r.PathValue("name")
	var v diffView
	if k, ok := flux.KindByID("kustomizations"); ok {
		if d, err := be.Get(r.Context(), k, ns, name); err == nil && d.RemoteTarget != "" {
			v.Err = fmt.Errorf("this Kustomization deploys to a remote cluster via kubeconfig Secret %q; live diff against the management cluster is skipped", d.RemoteTarget)
			s.render(w, http.StatusOK, "diff", v)
			return
		}
	}
	v.Result, v.Err = be.DiffKustomization(r.Context(), ns, name)
	if v.Err != nil {
		s.log.Warn("diffing kustomization", "namespace", ns, "name", name, "err", v.Err)
	}
	s.render(w, http.StatusOK, "diff", v)
}

type artifactView struct {
	Artifact *meta.Artifact
	Tree     *treeNode
	Count    int
	Total    int64
	Err      error
}

// handleArtifact serves the file tree of a source's artifact.
func (s *Server) handleArtifact(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok || !s.opts.ArtifactBrowser {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	namespace, name := r.PathValue("namespace"), r.PathValue("name")
	var v artifactView
	var files []artifact.File
	v.Artifact, files, v.Err = be.ArtifactFiles(r.Context(), k, namespace, name)
	if v.Err != nil {
		s.log.Warn("listing artifact files", "kind", k.ID, "namespace", namespace, "name", name, "err", v.Err)
	} else {
		v.Tree, v.Count, v.Total = buildTree(objectPath(k, namespace, name)+"/artifact/file"+s.clusterSuffix(s.selectedCluster(r)), files)
	}
	s.render(w, http.StatusOK, "artifact", v)
}

type artifactFileView struct {
	Content *artifact.Content
	Err     error
}

// handleArtifactFile serves one file of a source's artifact.
func (s *Server) handleArtifactFile(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok || !s.opts.ArtifactBrowser {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	var v artifactFileView
	v.Content, v.Err = be.ArtifactFile(r.Context(), k, r.PathValue("namespace"), r.PathValue("name"), r.URL.Query().Get("path"))
	status := http.StatusOK
	if errors.Is(v.Err, artifact.ErrNotFound) {
		status = http.StatusNotFound
	}
	s.render(w, status, "artifact-file", v)
}

type yamlView struct {
	YAML string
	Err  error
}

// handleYAML serves an object as YAML.
func (s *Server) handleYAML(w http.ResponseWriter, r *http.Request) {
	k, ok := flux.KindByID(r.PathValue("kind"))
	if !ok || !s.opts.YAMLView {
		http.NotFound(w, r)
		return
	}
	be, _ := s.backendFor(r)
	namespace, name := r.PathValue("namespace"), r.PathValue("name")
	var v yamlView
	v.YAML, v.Err = be.ObjectYAML(r.Context(), k, namespace, name)
	status := http.StatusOK
	switch {
	case apierrors.IsNotFound(v.Err):
		status = http.StatusNotFound
	case v.Err != nil:
		s.log.Warn("encoding object", "kind", k.ID, "namespace", namespace, "name", name, "err", v.Err)
	}
	s.render(w, status, "yaml", v)
}

// maxReleaseView caps the values and the manifest shown. Charts templating
// their CRDs render manifests of a few MiB.
const maxReleaseView = 4 << 20

type releaseView struct {
	Content           *store.ReleaseContent
	Values            string
	Manifest          string
	ValuesTruncated   bool
	ManifestTruncated bool
	ManifestSize      int64 // before truncation
	Err               error
}

// handleRelease serves the values and manifest of a HelmRelease's current
// Helm release. Values may hold credentials, so every request is authorized.
func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request) {
	if !s.opts.ReleaseContent {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store") // neither the browser nor a proxy may keep the values
	be, info := s.backendFor(r)
	ctx := authz.WithClusterTier(r.Context(), info.Tier)
	id := s.identity(r)
	ref := store.ObjectRef{Kind: helmv2.HelmReleaseKind, Namespace: r.PathValue("namespace"), Name: r.PathValue("name")}
	log := s.log.With("cluster", info.Name, "namespace", ref.Namespace, "name", ref.Name, "user", id.User)
	var v releaseView

	if s.requireUserHeader(id) {
		v.Err = errors.New("not authenticated: the " + s.opts.UserHeader + " header is missing")
		s.render(w, http.StatusUnauthorized, "release", v)
		return
	}
	if err := s.authorize(ctx, id, authz.VerbInspect, ref); err != nil {
		log.Warn("reading Helm release refused", "err", err)
		s.recordAudit(r, info.Name, "inspect", ref.String(), "", audit.StatusDenied, err)
		v.Err = err
		s.render(w, actionErrorStatus(err), "release", v)
		return
	}
	if k, ok := flux.KindByID("helmreleases"); ok {
		if d, err := be.Get(ctx, k, ref.Namespace, ref.Name); err == nil && d.RemoteTarget != "" {
			v.Err = fmt.Errorf("this HelmRelease deploys to a remote cluster via kubeconfig Secret %q; its Helm release Secret is stored on the target cluster and is not queried here", d.RemoteTarget)
			s.render(w, http.StatusOK, "release", v)
			return
		}
	}
	v.Content, v.Err = be.HelmReleaseContent(ctx, ref.Namespace, ref.Name)
	if v.Err != nil {
		if !errors.Is(v.Err, store.ErrNoRelease) {
			log.Warn("reading Helm release", "err", v.Err)
		}
		s.render(w, http.StatusOK, "release", v)
		return
	}
	log.Info("Helm release read") // values may hold credentials: keep track of who read them
	s.recordAudit(r, info.Name, "inspect", ref.String(), "read Helm release values & manifest", audit.StatusOK, nil)
	v.Values, v.ValuesTruncated = truncate(v.Content.Values, maxReleaseView)
	v.Manifest, v.ManifestTruncated = truncate(v.Content.Manifest, maxReleaseView)
	v.ManifestSize = int64(len(v.Content.Manifest))
	s.render(w, http.StatusOK, "release", v)
}

// truncate cuts s to at most n bytes, on a UTF-8 boundary.
func truncate(s string, n int) (string, bool) {
	if len(s) <= n {
		return s, false
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n], true
}

func objectPath(k flux.Kind, namespace, name string) string {
	return "/objects/" + k.ID + "/" + namespace + "/" + name
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if s.opts.Clusters != nil {
		if !s.opts.Clusters.Ready() {
			http.Error(w, "caches not synced", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
		return
	}
	if !s.backend.Ready() {
		http.Error(w, "caches not synced", http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write([]byte("ok"))
}

// staticHandler serves embedded assets. Templates reference them with
// ?v=<version>, so released builds can cache them forever.
func (s *Server) staticHandler(static fs.FS) http.Handler {
	files := http.StripPrefix("/static/", http.FileServerFS(static))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.opts.Version != "dev" && r.URL.Query().Get("v") == s.opts.Version {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
		files.ServeHTTP(w, r)
	})
}

// render executes a template into a buffer first, so that a template error
// yields a clean 500 rather than a truncated page.
func (s *Server) render(w http.ResponseWriter, status int, name string, data any) {
	var buf bytes.Buffer
	if err := s.tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		s.log.Error("rendering template", "template", name, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}
