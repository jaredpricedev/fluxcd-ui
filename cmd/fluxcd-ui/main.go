// Command fluxcd-ui serves a multi-cluster web UI for Flux CD with Keycloak
// OIDC authentication, 1-click root-cause diagnostics, interactive topology,
// and OCI + SemVer promotions.
package main

import (
	"context"
	"crypto/fips140"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/metrics"
	"github.com/jaredpricedev/fluxcd-ui/internal/notify"
	"github.com/jaredpricedev/fluxcd-ui/internal/oidc"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
	"github.com/jaredpricedev/fluxcd-ui/internal/web"
)

var version = "dev"

type appConfig struct {
	addr            string
	metricsAddr     string
	fluxNamespace   string
	clusterName     string
	clusterTier     string
	clustersConfig  string
	contexts        string
	secretNS        string
	secretSelector  string
	demoMode        bool
	demoGateMode    bool
	authorization   string
	subjectPrefix   string
	adminGroups     string
	operatorGroups  string
	viewerGroups    string
	operatorCanProd bool
	stateNamespace  string
	auditMax        int
	auditLogLines   bool
	auditWebhook    string
	auditToken      string
	policyConfig    string
	oidcCfg         oidc.Config
	ociCfg          promote.OCIConfig
	gitCfg          promote.GitConfig
	webOpts         web.Options
	notifyCfg       notifyConfig
}

func main() {
	var cfg appConfig
	flag.StringVar(&cfg.addr, "addr", ":8080", "HTTP listen address")
	flag.StringVar(&cfg.metricsAddr, "metrics-addr", ":9090", "listen address of the Prometheus /metrics endpoint (empty disables it)")
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn or error")
	logFormat := flag.String("log-format", "text", "log format: text or json")
	flag.BoolVar(&cfg.webOpts.Actions, "enable-actions", false, "allow suspending, resuming, reconciling, promoting, and freezing objects")
	flag.StringVar(&cfg.webOpts.SignOutURL, "sign-out-url", "", "sign-out endpoint of an authenticating proxy")
	flag.StringVar(&cfg.webOpts.UserHeader, "user-header", "", "request header carrying the user name set by an authenticating proxy")
	flag.StringVar(&cfg.webOpts.GroupsHeader, "groups-header", "", "request header carrying the user's groups set by the proxy")
	flag.StringVar(&cfg.webOpts.GroupsSeparator, "groups-separator", ",", `separator of the groups header ("|" for authentik)`)
	flag.StringVar(&cfg.authorization, "authorization", "none", `who may act: "none", "groups" (Keycloak/OIDC group roles), or "rbac" (Kubernetes RBAC)`)
	flag.StringVar(&cfg.subjectPrefix, "subject-prefix", "fluxcd-ui:", "prefix added to user and group names before checking K8s RBAC")
	flag.StringVar(&cfg.adminGroups, "admin-groups", "", "comma-separated Keycloak/OIDC groups with full admin rights (including prod promotions & freezes)")
	flag.StringVar(&cfg.operatorGroups, "operator-groups", "", "comma-separated Keycloak/OIDC groups with operator rights (reconcile, suspend, inspect, non-prod promote)")
	flag.StringVar(&cfg.viewerGroups, "viewer-groups", "", "comma-separated Keycloak/OIDC groups with read-only access")
	flag.BoolVar(&cfg.operatorCanProd, "operator-can-promote-prod", false, "allow operator-groups to promote and freeze production clusters")

	// Native Keycloak / OIDC flags.
	flag.StringVar(&cfg.oidcCfg.IssuerURL, "oidc-issuer-url", "", "OIDC issuer URL (e.g. https://keycloak.example.com/realms/platform)")
	flag.StringVar(&cfg.oidcCfg.ClientID, "oidc-client-id", "", "OIDC client ID")
	flag.StringVar(&cfg.oidcCfg.ClientSecret, "oidc-client-secret", os.Getenv("OIDC_CLIENT_SECRET"), "OIDC client secret (or OIDC_CLIENT_SECRET env)")
	flag.StringVar(&cfg.oidcCfg.ClientSecretFile, "oidc-client-secret-file", "", "path to file containing OIDC client secret")
	flag.StringVar(&cfg.oidcCfg.PublicURL, "oidc-public-url", "", "external base URL of fluxcd-ui for OIDC callbacks (e.g. https://flux.example.com)")
	oidcScopes := flag.String("oidc-scopes", "openid,profile,email", "comma-separated OIDC scopes")
	flag.StringVar(&cfg.oidcCfg.UsernameClaim, "oidc-username-claim", "preferred_username", "OIDC claim for username")
	flag.StringVar(&cfg.oidcCfg.GroupsClaim, "oidc-groups-claim", "groups", "OIDC claim for groups (Keycloak realm/client roles are also read)")
	oidcAllowed := flag.String("oidc-allowed-groups", "", "comma-separated Keycloak/OIDC groups allowed to access the UI (e.g. k8s-engineers,k8s-admins)")
	flag.StringVar(&cfg.oidcCfg.SessionSecret, "oidc-session-secret", os.Getenv("OIDC_SESSION_SECRET"), "secret used to encrypt OIDC session cookies (or OIDC_SESSION_SECRET env)")
	flag.BoolVar(&cfg.oidcCfg.InsecureSkipVerify, "oidc-insecure-skip-verify", false, "skip TLS verification when contacting the OIDC provider")

	// Multi-cluster flags.
	flag.StringVar(&cfg.fluxNamespace, "flux-namespace", "flux-system", "namespace of the Flux controllers")
	flag.StringVar(&cfg.clusterName, "cluster-name", "default", "display name of the cluster in single-cluster mode")
	flag.StringVar(&cfg.clusterTier, "cluster-tier", "dev", "environment tier in single-cluster mode: dev, staging, or prod")
	flag.StringVar(&cfg.clustersConfig, "clusters-config", "", "path to multi-cluster YAML config file")
	flag.StringVar(&cfg.contexts, "kubeconfig-contexts", "", `multi-cluster shorthand: "name:context[:tier],..."`)
	flag.StringVar(&cfg.secretNS, "cluster-secret-namespace", "", "namespace to discover remote cluster kubeconfig Secrets from")
	flag.StringVar(&cfg.secretSelector, "cluster-secret-selector", "fluxcd-ui.jaredpricedev.io/cluster=true", "label selector for remote cluster kubeconfig Secrets")
	flag.BoolVar(&cfg.demoMode, "demo", false, "run with a realistic 3-cluster (dev/staging/prod) in-memory demo fleet")
	flag.BoolVar(&cfg.demoGateMode, "demo-gate", false, "run a live freeze-gate demo in the shape of a kmbldr fleet: dev2 proves each build, dev1 is held until dev2 has soaked it (variant sources <app>-<ver>-<env>, Kustomizations on the management clusters, HelmReleases in cluster-<name> namespaces)")

	// Promotion flags (OCI Registry v2 & GitOps PR).
	flag.StringVar(&cfg.ociCfg.Username, "oci-username", os.Getenv("OCI_USERNAME"), "OCI registry username for direct tag promotion")
	flag.StringVar(&cfg.ociCfg.Password, "oci-password", os.Getenv("OCI_PASSWORD"), "OCI registry password/token for direct tag promotion")
	flag.BoolVar(&cfg.ociCfg.Insecure, "oci-insecure", false, "use plain HTTP for OCI registry promotions")
	flag.StringVar(&cfg.gitCfg.Provider, "git-provider", "", "Git provider for promotion PRs: github, gitlab, or gitea")
	flag.StringVar(&cfg.gitCfg.BaseURL, "git-base-url", "", "Git API base URL (optional for github/gitlab; required for gitea)")
	flag.StringVar(&cfg.gitCfg.Token, "git-token", os.Getenv("GIT_TOKEN"), "Git API token for opening promotion PRs")
	flag.StringVar(&cfg.gitCfg.TokenFile, "git-token-file", "", "path to file containing Git API token")

	// Feature toggles.
	flag.BoolVar(&cfg.webOpts.Logs, "controller-logs", true, "offer the Flux controllers' logs about an object in its drawer")
	flag.BoolVar(&cfg.webOpts.ArtifactBrowser, "artifact-browser", true, "offer to browse the files of a source's artifact")
	flag.BoolVar(&cfg.webOpts.Diff, "diff", true, "offer to diff a Kustomization's source with the cluster")
	flag.BoolVar(&cfg.webOpts.YAMLView, "yaml-view", true, "offer each object as YAML in its drawer")
	flag.BoolVar(&cfg.webOpts.ReleaseContent, "helm-release-content", false, "offer the values and manifest of a HelmRelease's current Helm release")
	flag.BoolVar(&cfg.webOpts.ManagedStatus, "managed-objects-status", true, "show the health of the objects a Kustomization or HelmRelease manages")
	// Release management: pipelines, gates, approvals, freeze windows.
	flag.StringVar(&cfg.policyConfig, "policy-config", "", "path to a YAML file with pipelines and freezeWindows (they may also be given in --clusters-config)")

	// Durable state and audit trail.
	flag.StringVar(&cfg.stateNamespace, "state-namespace", os.Getenv("POD_NAMESPACE"), "namespace whose ConfigMaps keep the audit trail, promotion requests and rollouts (default: the pod's namespace; empty out of cluster keeps them in memory)")
	flag.IntVar(&cfg.auditMax, "audit-max-entries", 1000, "audit entries kept (and shown on /audit)")
	flag.BoolVar(&cfg.auditLogLines, "audit-log", false, "also write every audit entry as a structured log line, for log shippers")
	flag.StringVar(&cfg.auditWebhook, "audit-webhook-url", "", "POST every audit entry as JSON to this URL (e.g. a SIEM HTTP collector)")
	flag.StringVar(&cfg.auditToken, "audit-webhook-token", os.Getenv("AUDIT_WEBHOOK_TOKEN"), "bearer token for --audit-webhook-url (or AUDIT_WEBHOOK_TOKEN env)")
	registerNotifyFlags(&cfg.notifyCfg)
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse() // also parses --kubeconfig, registered by controller-runtime

	if *showVersion {
		fmt.Println(version)
		return
	}

	cfg.oidcCfg.Scopes = splitCSV(*oidcScopes)
	cfg.oidcCfg.AllowedGroups = splitCSV(*oidcAllowed)
	cfg.webOpts.Version = version
	cfg.webOpts.Demo = cfg.demoMode || cfg.demoGateMode

	log, err := newLogger(*logLevel, *logFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := checkAuthorization(cfg.authorization, cfg.webOpts.UserHeader, cfg.oidcCfg.IssuerURL, cfg.subjectPrefix); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := run(cfg, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func checkAuthorization(mode, userHeader, oidcIssuer, prefix string) error {
	switch mode {
	case "none":
		return nil
	case "groups":
		if userHeader == "" && oidcIssuer == "" {
			return errors.New("--authorization=groups requires --oidc-issuer-url or --user-header")
		}
		return nil
	case "rbac":
		if userHeader == "" && oidcIssuer == "" {
			return errors.New("--authorization=rbac requires --oidc-issuer-url or --user-header")
		}
		if err := authz.ValidatePrefix(prefix); err != nil {
			return fmt.Errorf("--subject-prefix: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("invalid --authorization %q: want none, groups or rbac", mode)
	}
}

func run(cfg appConfig, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	broker := store.NewBroker(300 * time.Millisecond)
	auditLog := audit.New(cfg.auditMax, func() { broker.Notify("audit") })
	cfg.webOpts.Audit = auditLog
	if cfg.auditLogLines {
		auditLog.AddSink(audit.LogSink(log.With("component", "audit")))
	}
	if cfg.auditWebhook != "" {
		auditLog.AddSink(audit.WebhookSink(cfg.auditWebhook, cfg.auditToken, log))
	}
	notifier, err := newNotifier(cfg.notifyCfg, cfg.oidcCfg.PublicURL, log)
	if err != nil {
		return err
	}
	cfg.webOpts.Notifier = notifier

	if cfg.ociCfg.Username != "" || cfg.ociCfg.Password != "" {
		cfg.webOpts.OCIPromoter = promote.NewOCIPromoter(cfg.ociCfg)
	}
	gitPromoter, err := promote.NewGitPRPromoter(cfg.gitCfg)
	if err != nil {
		return err
	}
	cfg.webOpts.GitPromoter = gitPromoter

	var (
		mgr      *cluster.Manager
		primary  *store.Store
		gateDemo *demo.GateDemo
	)

	if cfg.demoGateMode {
		log.Info("starting the live freeze-gate demo: dev2 proves, dev1 is held")
		gateDemo, err = demo.BuildGateDemo(broker, auditLog, log)
		if err != nil {
			return err
		}
		mgr = gateDemo.Manager
		cl, _ := mgr.Get(mgr.DefaultName())
		primary = cl.Store
		cfg.webOpts.Clusters = mgr
		cfg.webOpts.OCIPromoter = gateDemo.OCIPromoter
		cfg.webOpts.DemoPush = gateDemo.PushBuild
		cfg.webOpts.DemoApps = gateDemo.Apps
	} else if cfg.demoMode {
		log.Info("starting in multi-cluster demo mode (dev, staging, prod)")
		mgr, err = demo.BuildManager(broker, auditLog, log)
		if err != nil {
			return err
		}
		cl, _ := mgr.Get(mgr.DefaultName())
		primary = cl.Store
		cfg.webOpts.Clusters = mgr
		cfg.webOpts.ReleaseContent = true
		if cfg.webOpts.OCIPromoter == nil {
			cfg.webOpts.OCIPromoter = promote.NewOCIPromoter(promote.OCIConfig{})
		}
	} else {
		mgr = cluster.NewManager(broker, log)
		var clusterCfgs []cluster.ClusterConfig
		switch {
		case cfg.clustersConfig != "":
			clusterCfgs, err = cluster.LoadConfigFile(cfg.clustersConfig)
			if err != nil {
				return err
			}
		case cfg.contexts != "":
			clusterCfgs = cluster.ParseContextsFlag(cfg.contexts, "", cfg.fluxNamespace)
		}

		// hubCfg is the cluster fluxcd-ui runs in (or the kubeconfig's current
		// context): the single cluster in single-cluster mode, and where
		// kubeconfig Secrets of remote clusters are discovered.
		var hubCfg *rest.Config
		if len(clusterCfgs) > 0 {
			for _, cc := range clusterCfgs {
				if cc.FluxNamespace == "" {
					cc.FluxNamespace = cfg.fluxNamespace
				}
				if err := mgr.Connect(cc, "fluxcd-ui/"+version); err != nil {
					log.Warn("failed to connect cluster", "cluster", cc.Name, "err", err)
				}
			}
		} else {
			if hubCfg, err = config.GetConfig(); err != nil {
				return fmt.Errorf("loading kubeconfig: %w", err)
			}
			restCfg := rest.CopyConfig(hubCfg)
			restCfg.UserAgent = "fluxcd-ui/" + version
			st, err := store.NewForCluster(restCfg, broker, cfg.fluxNamespace, log)
			if err != nil {
				return err
			}
			primary = st
			mgr.Add(cluster.ClusterConfig{
				Name:          cfg.clusterName,
				DisplayName:   cfg.clusterName,
				Tier:          cfg.clusterTier,
				FluxNamespace: cfg.fluxNamespace,
			}, st, nil)
		}

		// Secret discovery adds remote clusters in every mode, including
		// alongside a static --clusters-config.
		if cfg.secretNS != "" {
			if hubCfg == nil {
				if hubCfg, err = config.GetConfig(); err != nil {
					return fmt.Errorf("loading kubeconfig for cluster secret discovery: %w", err)
				}
			}
			discoverClusters(ctx, mgr, hubCfg, broker, &cfg, log)
		}
		// Freeze windows and promotions need the manager, even with one cluster.
		cfg.webOpts.Clusters = mgr

		if primary == nil {
			if cl, ok := mgr.Get(mgr.DefaultName()); ok {
				primary = cl.Store
			}
		}
		if primary == nil {
			return errors.New("no Kubernetes cluster could be connected")
		}
	}

	st, err := openState(cfg, log)
	if err != nil {
		return err
	}
	auditLog.Attach(st)
	go auditLog.Run(ctx, 3*time.Second, log)

	var policy *release.Policy
	if gateDemo != nil && cfg.policyConfig == "" {
		policy = gateDemo.Policy
	} else {
		policy, err = loadPolicy(cfg)
		if err != nil {
			return err
		}
	}
	rel := release.NewService(policy, mgr, &release.Executor{
		Clusters: mgr, OCI: cfg.webOpts.OCIPromoter, Git: cfg.webOpts.GitPromoter,
	}, st, auditLog, log.With("component", "release"))
	cfg.webOpts.Release = rel
	rel.OnEvent = func(e release.Event) {
		link := notify.PromotionsLink
		if e.Type == release.EventFreeze {
			link = notify.ClusterLink(e.Cluster)
		}
		notifier.Notify(notify.Event{
			Type: e.Type, Severity: e.Severity, Title: e.Title, Text: e.Text,
			Cluster: e.Cluster, Tier: e.Tier, Kind: e.Kind, Namespace: e.Namespace, Name: e.Name,
			Version: e.Version, By: e.By, Link: link,
		})
	}
	if len(policy.Pipelines) > 0 {
		log.Info("release pipelines configured", "pipelines", len(policy.Pipelines))
	}
	for _, w := range policy.Warnings() {
		log.Warn("release policy", "warning", w)
	}
	if cfg.demoMode {
		if err := demo.SeedHistory(ctx, rel.History); err != nil {
			log.Warn("seeding the demo deployment history", "err", err)
		}
	}
	if !cfg.webOpts.Actions && (len(policy.Pipelines) > 0 || len(policy.FreezeWindows) > 0) {
		log.Info("actions are disabled: pipelines and freeze windows are shown but not run (start with --enable-actions)")
	}

	switch cfg.authorization {
	case "groups":
		gr := authz.NewGroupRoles(authz.GroupRoleConfig{
			AdminGroups:     splitCSV(cfg.adminGroups),
			OperatorGroups:  splitCSV(cfg.operatorGroups),
			ViewerGroups:    splitCSV(cfg.viewerGroups),
			OperatorCanProd: cfg.operatorCanProd,
		})
		cfg.webOpts.Authorizer = gr
		cfg.webOpts.GroupRoles = gr
	case "rbac":
		restCfg, err := config.GetConfig()
		if err != nil {
			return fmt.Errorf("loading kubeconfig for rbac: %w", err)
		}
		c, err := client.New(restCfg, client.Options{})
		if err != nil {
			return fmt.Errorf("creating client: %w", err)
		}
		if cfg.webOpts.Authorizer, err = authz.NewRBAC(c, cfg.subjectPrefix, 30*time.Second); err != nil {
			return err
		}
	}

	var handler http.Handler
	var oidcProv *oidc.Provider
	if cfg.oidcCfg.IssuerURL != "" {
		oidcProv, err = oidc.New(ctx, cfg.oidcCfg, log)
		if err != nil {
			return fmt.Errorf("initializing OIDC: %w", err)
		}
		cfg.webOpts.OIDCEnabled = true
	}

	srv, err := web.New(primary, broker, cfg.webOpts, log)
	if err != nil {
		return err
	}
	handler = srv
	if oidcProv != nil {
		handler = oidcProv.Middleware(srv)
	} else if cfg.demoGateMode && cfg.webOpts.UserHeader == "" {
		demoID := authz.Identity{User: "jared", Groups: []string{"k8s-admins", "k8s-engineers"}}
		next := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(authz.WithIdentity(r.Context(), demoID)))
		})
	}

	errs := make(chan error, 3)
	if cfg.metricsAddr != "" {
		m := metrics.New(version, mgr, rel, log.With("component", "metrics"))
		handler = m.Instrument(handler, routeOf(srv))
		go func() {
			if err := m.Serve(ctx, cfg.metricsAddr, log); err != nil {
				errs <- fmt.Errorf("serving metrics: %w", err)
			}
		}()
	}
	if !cfg.demoMode && !cfg.demoGateMode {
		go func() {
			if err := mgr.Start(ctx); err != nil {
				errs <- fmt.Errorf("running cluster caches: %w", err)
			}
		}()
	}
	mgr.OnFreezeExpired = func(name, tier string, prev cluster.FreezeState, resumed int, ferr error) {
		by := "schedule:expiry"
		if prev.Window != "" {
			by = "schedule:" + prev.Window
		}
		detail := fmt.Sprintf("Freeze expired (%s): resumed %d resources", prev.Reason, resumed)
		status := audit.StatusOK
		errText := ""
		if ferr != nil {
			status = audit.StatusError
			errText = ferr.Error()
		}
		auditLog.Record(audit.Entry{
			User: by, Cluster: name, Action: "unfreeze", Target: "cluster/" + name,
			Detail: detail, Status: status, Error: errText,
		})
		if ferr == nil {
			notifier.Notify(notify.Event{
				Type: notify.TypeUnfreeze, Severity: "info",
				Title:   fmt.Sprintf("%s freeze expired", name),
				Text:    detail + ".",
				Cluster: name, Tier: tier, By: by, Link: notify.ClusterLink(name),
			})
		}
	}

	// Singleton background loops (release controller, freeze expiry, failure
	// notification watcher) run under the leader Lease so multi-replica
	// deployments never duplicate promotions, unfreezes or alerts.
	watchDiagnoses := notifier != nil && cfg.notifyCfg.diagnoses && mgr != nil
	var leaderDone chan struct{}
	if cfg.webOpts.Actions || watchDiagnoses {
		leaderDone = make(chan struct{})
		go func() {
			defer close(leaderDone)
			runAsLeader(ctx, cfg, log, func(leaderCtx context.Context) {
				var wg sync.WaitGroup
				if cfg.webOpts.Actions {
					tickEvery := 15 * time.Second
					if cfg.demoGateMode {
						tickEvery = 3 * time.Second
					}
					wg.Go(func() {
						rel.Reconcile(leaderCtx)
						runEvery(leaderCtx, tickEvery, rel.Reconcile)
					})
					wg.Go(func() {
						mgr.WatchFreezes(leaderCtx)
					})
				}
				if watchDiagnoses {
					wg.Go(func() {
						runNotifyWatcher(leaderCtx, cfg.notifyCfg, mgr, notifier, log)
					})
				}
				wg.Wait()
			})
		}()
	}

	httpSrv := &http.Server{
		Addr:              cfg.addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Info("listening", "addr", cfg.addr, "version", version, "demo", cfg.demoMode,
			"actions", cfg.webOpts.Actions, "authorization", cfg.authorization, "oidc", cfg.webOpts.OIDCEnabled,
			"fips140", fips140.Enabled())
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}()

	var runErr error
	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case runErr = <-errs:
		stop()
	}

	broker.Close()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = httpSrv.Shutdown(shutdownCtx)
	if leaderDone != nil {
		// Wait for runAsLeader to release the Lease (ReleaseOnCancel) before
		// exiting so a standby replica takes over immediately instead of
		// waiting out LeaseDuration.
		select {
		case <-leaderDone:
		case <-shutdownCtx.Done():
		}
	}
	notifier.Close(shutdownCtx)
	mgr.Close()
	if runErr != nil {
		return runErr
	}
	return err
}

// routeOf names the route of a request for the HTTP metrics: the UI's
// route pattern, or one of the OIDC endpoints the middleware serves.
func routeOf(srv *web.Server) func(*http.Request) string {
	return func(r *http.Request) string {
		switch r.URL.Path {
		case "/auth/login", "/auth/callback", "/auth/logout":
			return r.URL.Path
		}
		return srv.Route(r)
	}
}

// loadPolicy reads pipelines and freeze windows; demo mode has its own.
func loadPolicy(cfg appConfig) (*release.Policy, error) {
	if cfg.demoMode && cfg.policyConfig == "" {
		return demo.Policy(), nil
	}
	clustersFile := cfg.clustersConfig
	if cfg.demoMode || cfg.demoGateMode {
		clustersFile = ""
	}
	return release.LoadPolicy(clustersFile, cfg.policyConfig)
}

// runEvery calls fn every interval until ctx is done.
func runEvery(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn(ctx)
		}
	}
}

// stateNamespace is the namespace that keeps durable state and the
// controller's leader lease: empty in demo mode and out of cluster.
func stateNamespace(cfg appConfig) string {
	if cfg.demoMode || cfg.demoGateMode {
		return ""
	}
	if cfg.stateNamespace != "" {
		return cfg.stateNamespace
	}
	if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		return strings.TrimSpace(string(raw))
	}
	return ""
}

// runAsLeader runs fn while this replica holds the release controller's
// Lease, so that only one replica promotes, verifies, expires freezes, rolls
// back, and sends failure alerts. With no state namespace (demo, out of
// cluster) it simply runs fn.
func runAsLeader(ctx context.Context, cfg appConfig, log *slog.Logger, fn func(context.Context)) {
	ns := stateNamespace(cfg)
	if ns == "" {
		log.Warn("no state namespace: singleton controllers run in this process without leader election; " +
			"if fluxcd-ui also runs in a cluster it manages, start this one with --state-namespace set to that release's namespace")
		fn(ctx)
		return
	}
	for ctx.Err() == nil {
		restCfg, err := config.GetConfig()
		var cs *kubernetes.Clientset
		if err == nil {
			cs, err = kubernetes.NewForConfig(restCfg)
		}
		if err != nil {
			log.Error("leader election unavailable; retrying before starting controllers", "namespace", ns, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}
		id := os.Getenv("POD_NAME")
		if id == "" {
			id, _ = os.Hostname()
		}
		id += "_" + strconv.FormatInt(time.Now().UnixNano(), 36)
		lock := &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Namespace: ns, Name: "fluxcd-ui-release-controller"},
			Client:     cs.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: id},
		}
		leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
			Lock: lock, ReleaseOnCancel: true,
			LeaseDuration: 30 * time.Second, RenewDeadline: 20 * time.Second, RetryPeriod: 5 * time.Second,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(ctx context.Context) {
					log.Info("leading singleton controllers", "identity", id)
					fn(ctx)
				},
				OnStoppedLeading: func() { log.Info("stopped leading singleton controllers", "identity", id) },
			},
		})
	}
}

// openState returns where durable records are kept: ConfigMaps in
// --state-namespace of the cluster fluxcd-ui runs in, or memory in demo mode
// and when no namespace is known.
func openState(cfg appConfig, log *slog.Logger) (state.Store, error) {
	ns := stateNamespace(cfg)
	if ns == "" {
		if !cfg.demoMode && !cfg.demoGateMode {
			log.Warn("no --state-namespace: the audit trail, promotion requests and rollouts are kept in memory only")
		}
		return state.NewMemory(), nil
	}
	restCfg, err := config.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("loading kubeconfig for state: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	c, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("creating state client: %w", err)
	}
	log.Info("keeping durable state in ConfigMaps", "namespace", ns)
	return state.NewConfigMaps(c, ns), nil
}

func splitCSV(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func newLogger(level, format string) (*slog.Logger, error) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("invalid --log-level %q", level)
	}
	opts := &slog.HandlerOptions{Level: lvl}

	var h slog.Handler
	switch format {
	case "text":
		h = slog.NewTextHandler(os.Stderr, opts)
	case "json":
		h = slog.NewJSONHandler(os.Stderr, opts)
	default:
		return nil, fmt.Errorf("invalid --log-format %q", format)
	}

	ctrllog.SetLogger(logr.FromSlogHandler(h))
	klog.SetLogger(logr.FromSlogHandler(h))
	return slog.New(h), nil
}

// discoverClusters adds the remote clusters whose kubeconfig Secrets match the
// configured selector. A Secret naming a cluster that is already configured is
// skipped, so that a static entry always wins.
func discoverClusters(ctx context.Context, mgr *cluster.Manager, hubCfg *rest.Config, broker *store.Broker, cfg *appConfig, log *slog.Logger) {
	cfgs, rests, err := cluster.DiscoverFromSecrets(ctx, hubCfg, cfg.secretNS, cfg.secretSelector, cfg.fluxNamespace)
	if err != nil {
		log.Warn("cluster secret discovery failed", "namespace", cfg.secretNS, "err", err)
		return
	}
	added := 0
	for i, sc := range cfgs {
		if _, exists := mgr.Get(sc.Name); exists {
			log.Warn("discovered cluster has the name of a configured cluster, skipping", "cluster", sc.Name)
			continue
		}
		rests[i].UserAgent = "fluxcd-ui/" + version
		st, err := store.NewForCluster(rests[i], broker, sc.FluxNamespace, log.With("cluster", sc.Name))
		if err != nil {
			log.Warn("failed to connect discovered cluster", "cluster", sc.Name, "err", err)
		}
		mgr.Add(sc, st, err)
		added++
	}
	log.Info("discovered clusters from secrets", "namespace", cfg.secretNS, "selector", cfg.secretSelector, "clusters", added)
}
