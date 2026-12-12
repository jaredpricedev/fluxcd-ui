// Package cluster manages one or more Kubernetes clusters (multi-cluster hub
// mode), per-cluster environment metadata (dev/staging/prod), and deployment
// freeze windows.
package cluster

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// ConfigFile is the YAML schema loaded by --clusters-config.
type ConfigFile struct {
	Clusters []ClusterConfig `json:"clusters" yaml:"clusters"`
}

// ClusterConfig configures a single cluster entry in multi-cluster hub mode.
type ClusterConfig struct {
	Name          string `json:"name" yaml:"name"`
	DisplayName   string `json:"displayName,omitempty" yaml:"displayName,omitempty"`
	Tier          string `json:"tier,omitempty" yaml:"tier,omitempty"`   // dev, staging, prod
	Order         int    `json:"order,omitempty" yaml:"order,omitempty"` // promotion column order
	Kubeconfig    string `json:"kubeconfig,omitempty" yaml:"kubeconfig,omitempty"`
	Context       string `json:"context,omitempty" yaml:"context,omitempty"`
	InCluster     bool   `json:"inCluster,omitempty" yaml:"inCluster,omitempty"`
	FluxNamespace string `json:"fluxNamespace,omitempty" yaml:"fluxNamespace,omitempty"`
	// Promotion metadata for OCI + SemVer and GitOps PR workflows.
	OCITag    string `json:"ociTag,omitempty" yaml:"ociTag,omitempty"`       // e.g. dev, staging, prod
	GitRepo   string `json:"gitRepo,omitempty" yaml:"gitRepo,omitempty"`     // e.g. org/fleet-infra
	GitBranch string `json:"gitBranch,omitempty" yaml:"gitBranch,omitempty"` // e.g. main
	GitPath   string `json:"gitPath,omitempty" yaml:"gitPath,omitempty"`     // e.g. clusters/prod

	// Workloads names the workload clusters this cluster's Flux deploys to
	// through spec.kubeConfig.secretRef. They give the fleet map display
	// names and regions; a target that is not listed is still shown, named
	// after its kubeconfig Secret.
	Workloads []WorkloadConfig `json:"workloads,omitempty" yaml:"workloads,omitempty"`
}

// WorkloadConfig is a workload cluster a management cluster deploys to.
type WorkloadConfig struct {
	Name        string `json:"name" yaml:"name"`
	DisplayName string `json:"displayName,omitempty" yaml:"displayName,omitempty"`
	// SecretRef is the kubeconfig Secret the Kustomizations and
	// HelmReleases name in spec.kubeConfig.secretRef.name. When every
	// target's Secret has the same generic name ("kubeconfig", one in each
	// cluster-<name> namespace), give it as namespace/name.
	SecretRef string `json:"secretRef" yaml:"secretRef"`
	Region    string `json:"region,omitempty" yaml:"region,omitempty"`
}

// FreezeState tracks an active deployment freeze on a cluster/environment.
type FreezeState struct {
	Active    bool
	Reason    string
	By        string
	Since     time.Time
	ExpiresAt time.Time // zero means manual unfreeze
	Targets   []string  // Flux objects suspended by this freeze
	// Namespaces limits the freeze to these namespaces; empty freezes all.
	Namespaces []string
	// Window names the scheduled freeze window that started it, if any.
	Window string
}

// Covers reports whether the freeze applies to objects in namespace.
func (fs FreezeState) Covers(namespace string) bool {
	return fs.Active && NamespaceMatches(fs.Namespaces, namespace)
}

// NamespaceMatches reports whether namespace matches one of patterns (glob
// patterns like "team-*"); no patterns match every namespace.
func NamespaceMatches(patterns []string, namespace string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, p := range patterns {
		if ok, _ := path.Match(p, namespace); ok || p == namespace {
			return true
		}
	}
	return false
}

// AnnotationFreezeExempt, set to "true" on a Kustomization, HelmRelease or
// promoted source, keeps it out of freezes: it is neither suspended nor
// blocked from promotion.
const AnnotationFreezeExempt = "fluxcd-ui.jaredpricedev.io/freeze-exempt"

// FreezeExempt reports whether annotations exempt an object from freezes.
func FreezeExempt(annotations map[string]string) bool {
	v, err := strconv.ParseBool(strings.TrimSpace(annotations[AnnotationFreezeExempt]))
	return err == nil && v
}

// FreezeOptions describe a freeze.
type FreezeOptions struct {
	Reason string
	By     string
	// Duration or ExpiresAt end the freeze automatically; zero is manual.
	Duration  time.Duration
	ExpiresAt time.Time
	// Namespaces limits the freeze to these namespaces (glob patterns).
	Namespaces []string
	// Window names the scheduled freeze window making the freeze.
	Window string
}

// Cluster represents one managed Kubernetes cluster in the hub.
type Cluster struct {
	Config    ClusterConfig
	Store     *store.Store
	Connected bool
	Err       error
}

// Info is a read-only summary of a cluster for templates and API responses.
type Info struct {
	Name        string
	DisplayName string
	Tier        string
	Order       int
	OCITag      string
	GitRepo     string
	GitBranch   string
	GitPath     string
	Connected   bool
	Err         string
	Freeze      FreezeState
	Workloads   []WorkloadConfig
}

// Manager holds all configured clusters and coordinates multi-cluster startup,
// lookups, and freeze windows.
type Manager struct {
	mu       sync.RWMutex
	order    []string
	clusters map[string]*Cluster
	freezes  map[string]FreezeState
	broker   *store.Broker
	log      *slog.Logger

	// OnFreezeExpired, when set, is called after WatchFreezes automatically
	// unfreezes a cluster whose timed freeze expired.
	OnFreezeExpired func(clusterName, tier string, prev FreezeState, resumed int, err error)
}

// NewManager creates an empty Manager sharing broker for SSE updates.
func NewManager(broker *store.Broker, log *slog.Logger) *Manager {
	if log == nil {
		log = slog.Default()
	}
	return &Manager{
		clusters: map[string]*Cluster{},
		freezes:  map[string]FreezeState{},
		broker:   broker,
		log:      log,
	}
}

// LoadConfigFile parses a clusters.yaml file.
func LoadConfigFile(path string) ([]ClusterConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading clusters config %s: %w", path, err)
	}
	var cf ConfigFile
	if err := yaml.Unmarshal(raw, &cf); err != nil {
		return nil, fmt.Errorf("parsing clusters config %s: %w", path, err)
	}
	if len(cf.Clusters) == 0 {
		return nil, fmt.Errorf("clusters config %s defines no clusters", path)
	}
	return cf.Clusters, nil
}

// ParseContextsFlag parses a comma-separated list of "name:context[:tier]"
// entries (e.g. "dev:kind-dev:dev,staging:kind-staging:staging,prod:kind-prod:prod").
func ParseContextsFlag(spec, kubeconfigPath, fluxNamespace string) []ClusterConfig {
	var out []ClusterConfig
	for i, raw := range strings.Split(spec, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		parts := strings.Split(raw, ":")
		name := strings.TrimSpace(parts[0])
		ctxName := name
		tier := inferTier(name)
		if len(parts) >= 2 && strings.TrimSpace(parts[1]) != "" {
			ctxName = strings.TrimSpace(parts[1])
		}
		if len(parts) >= 3 && strings.TrimSpace(parts[2]) != "" {
			tier = strings.TrimSpace(parts[2])
		}
		out = append(out, ClusterConfig{
			Name:          name,
			DisplayName:   strings.ToUpper(name[:1]) + name[1:],
			Tier:          tier,
			Order:         i + 1,
			Kubeconfig:    kubeconfigPath,
			Context:       ctxName,
			FluxNamespace: fluxNamespace,
			OCITag:        tier,
		})
	}
	return out
}

// DiscoverFromSecrets loads additional clusters from Kubernetes Secrets matching
// labelSelector in namespace (using the "kubeconfig" or "value" key).
func DiscoverFromSecrets(ctx context.Context, hubCfg *rest.Config, namespace, labelSelector, defaultFluxNS string) ([]ClusterConfig, []*rest.Config, error) {
	cs, err := kubernetes.NewForConfig(hubCfg)
	if err != nil {
		return nil, nil, err
	}
	list, err := cs.CoreV1().Secrets(namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err != nil {
		return nil, nil, fmt.Errorf("listing cluster secrets in %s: %w", namespace, err)
	}
	var cfgs []ClusterConfig
	var restCfgs []*rest.Config
	for i, sec := range list.Items {
		raw := sec.Data["kubeconfig"]
		if len(raw) == 0 {
			raw = sec.Data["value"]
		}
		if len(raw) == 0 {
			continue
		}
		rc, err := clientcmd.RESTConfigFromKubeConfig(raw)
		if err != nil {
			continue
		}
		cfgs = append(cfgs, configFromSecret(&sec, i, defaultFluxNS))
		restCfgs = append(restCfgs, rc)
	}
	return cfgs, restCfgs, nil
}

// configFromSecret describes a discovered cluster from its Secret's
// annotations; i orders it after the configured clusters.
func configFromSecret(sec *corev1.Secret, i int, defaultFluxNS string) ClusterConfig {
	name := cmp.Or(sec.Annotations["fluxcd-ui/cluster-name"], sec.Name)
	tier := cmp.Or(sec.Annotations["fluxcd-ui/tier"], inferTier(name))
	// The workload clusters it deploys to, as YAML or JSON:
	// [{name: stg-east, secretRef: stg-east-kubeconfig, region: us-east-1}].
	var workloads []WorkloadConfig
	if v := sec.Annotations["fluxcd-ui/workloads"]; v != "" {
		if err := yaml.Unmarshal([]byte(v), &workloads); err != nil {
			workloads = nil
		}
	}
	return ClusterConfig{
		Name:          name,
		DisplayName:   cmp.Or(sec.Annotations["fluxcd-ui/display-name"], name),
		Tier:          tier,
		Order:         discoveredOrder(sec.Annotations["fluxcd-ui/order"], i),
		FluxNamespace: cmp.Or(sec.Annotations["fluxcd-ui/flux-namespace"], defaultFluxNS),
		OCITag:        cmp.Or(sec.Annotations["fluxcd-ui/oci-tag"], tier),
		GitRepo:       sec.Annotations["fluxcd-ui/git-repo"],
		GitBranch:     sec.Annotations["fluxcd-ui/git-branch"],
		GitPath:       sec.Annotations["fluxcd-ui/git-path"],
		Workloads:     workloads,
	}
}

// Add registers a pre-built cluster store (useful for single-cluster, tests, and demo mode).
func (m *Manager) Add(cfg ClusterConfig, st *store.Store, err error) {
	normalizeConfig(&cfg)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.clusters[cfg.Name]; !exists {
		m.order = append(m.order, cfg.Name)
	}
	m.clusters[cfg.Name] = &Cluster{
		Config:    cfg,
		Store:     st,
		Connected: st != nil && err == nil,
		Err:       err,
	}
	slices.SortFunc(m.order, func(a, b string) int {
		ca, cb := m.clusters[a].Config, m.clusters[b].Config
		return cmp.Or(cmp.Compare(ca.Order, cb.Order), cmp.Compare(ca.Name, cb.Name))
	})
}

// Connect builds a Store for cfg from its kubeconfig/in-cluster config and adds it.
func (m *Manager) Connect(cfg ClusterConfig, userAgent string) error {
	normalizeConfig(&cfg)
	rc, err := buildRESTConfig(cfg)
	if err != nil {
		m.Add(cfg, nil, err)
		return err
	}
	rc.UserAgent = userAgent
	st, err := store.NewForCluster(rc, m.broker, cfg.FluxNamespace, m.log.With("cluster", cfg.Name))
	if err != nil {
		m.Add(cfg, nil, err)
		return err
	}
	m.Add(cfg, st, nil)
	return nil
}

// Start launches all cluster informers until ctx is cancelled. Call
// WatchFreezes separately (under leader election in multi-replica setups) to
// expire timed freezes.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.RLock()
	list := make([]*Cluster, 0, len(m.order))
	for _, name := range m.order {
		list = append(list, m.clusters[name])
	}
	m.mu.RUnlock()

	var wg sync.WaitGroup
	for _, cl := range list {
		if cl.Store == nil {
			continue
		}
		wg.Go(func() {
			if err := cl.Store.Start(ctx); err != nil && ctx.Err() == nil {
				m.log.Error("cluster store stopped", "cluster", cl.Config.Name, "err", err)
			}
		})
	}
	<-ctx.Done()
	wg.Wait()
	return nil
}

// Close releases temporary resources of every cluster store.
func (m *Manager) Close() {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, cl := range m.clusters {
		if cl.Store != nil {
			cl.Store.Close()
		}
	}
}

// Clusters returns metadata for all clusters in promotion order.
func (m *Manager) Clusters() []Info {
	m.syncAllFreezes(context.Background())
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Info, 0, len(m.order))
	for _, name := range m.order {
		cl := m.clusters[name]
		info := Info{
			Name:        cl.Config.Name,
			DisplayName: cl.Config.DisplayName,
			Tier:        cl.Config.Tier,
			Order:       cl.Config.Order,
			OCITag:      cl.Config.OCITag,
			GitRepo:     cl.Config.GitRepo,
			GitBranch:   cl.Config.GitBranch,
			GitPath:     cl.Config.GitPath,
			Connected:   cl.Connected,
			Freeze:      m.freezes[name],
			Workloads:   cl.Config.Workloads,
		}
		if cl.Err != nil {
			info.Err = cl.Err.Error()
		} else if cl.Store != nil {
			if werr := cl.Store.WatchErr(); werr != nil {
				info.Connected = false
				info.Err = store.ShortWatchErr(werr)
			}
		}
		out = append(out, info)
	}
	return out
}

// DefaultName returns the first configured cluster name.
func (m *Manager) DefaultName() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.order) == 0 {
		return ""
	}
	return m.order[0]
}

// Get returns a cluster by name (or the default cluster when name is empty).
func (m *Manager) Get(name string) (*Cluster, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if name == "" && len(m.order) > 0 {
		name = m.order[0]
	}
	cl, ok := m.clusters[name]
	return cl, ok
}

// Ready reports whether all connected clusters have synced their initial caches.
func (m *Manager) Ready() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, cl := range m.clusters {
		if cl.Store != nil && !cl.Store.Ready() {
			return false
		}
	}
	return true
}

// FreezeMeta is the metadata of a freeze, stored as JSON in the
// store.FreezeAnnotation of every object the freeze suspended.
type FreezeMeta struct {
	Reason    string    `json:"reason"`
	By        string    `json:"by"`
	Since     time.Time `json:"since"`
	ExpiresAt time.Time `json:"expiresAt,omitzero"`
	// Namespaces and Window, see FreezeState.
	Namespaces []string `json:"namespaces,omitempty"`
	Window     string   `json:"window,omitempty"`
}

// ErrAlreadyFrozen is returned when freezing a cluster that is frozen.
var ErrAlreadyFrozen = errors.New("cluster is already frozen: unfreeze it first")

// Freeze suspends all active Kustomizations and HelmReleases in clusterName and
// records the freeze, with its optional auto-expiry, in an annotation on each
// object it suspends, so that the freeze outlives this process.
func (m *Manager) Freeze(ctx context.Context, clusterName, reason, user string, duration time.Duration) (FreezeState, error) {
	return m.FreezeWith(ctx, clusterName, FreezeOptions{Reason: reason, By: user, Duration: duration})
}

// FreezeTargets is shared by the review screen and the freeze writer.
func (m *Manager) FreezeTargets(ctx context.Context, name string, namespaces []string) ([]string, error) {
	cl, ok := m.Get(name)
	if !ok || cl.Store == nil {
		return nil, fmt.Errorf("cluster %q not available", name)
	}
	fs := FreezeState{Active: true, Namespaces: namespaces}
	var targets []string
	for _, id := range store.FreezeKinds {
		k, ok := flux.KindByID(id)
		if !ok || !cl.Store.State(id).Synced {
			continue
		}
		rows, err := cl.Store.List(ctx, k)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			if r.Status.State == flux.StateSuspended || !fs.Covers(r.Namespace) {
				continue
			}
			ann, err := cl.Store.Annotations(ctx, k, r.Namespace, r.Name)
			if err != nil {
				return nil, err
			}
			if !FreezeExempt(ann) {
				targets = append(targets, id+"/"+r.Namespace+"/"+r.Name)
			}
		}
	}
	slices.Sort(targets)
	return targets, nil
}

// UnfreezeTargets includes only objects still owned by this freeze.
func (m *Manager) UnfreezeTargets(ctx context.Context, cl *Cluster) []string {
	name := cl.Config.Name
	fs := m.FreezeOf(name)

	// The annotations are the source of truth: an object an operator resumed
	// or suspended explicitly during the freeze has lost its annotation and
	// is left alone. Only while the cache is not synced, fall back to the
	// objects this process recorded.
	targets := map[string]bool{}
	if objs, synced, err := cl.Store.FrozenObjects(ctx); err == nil && synced {
		for _, o := range objs {
			targets[o.KindID+"/"+o.Namespace+"/"+o.Name] = true
		}
	} else {
		for _, t := range fs.Targets {
			targets[t] = true
		}
	}

	return slices.Sorted(maps.Keys(targets))
}

// FreezeWith freezes clusterName as opts describe: the Kustomizations and
// HelmReleases in its namespaces are suspended, except those annotated
// AnnotationFreezeExempt.
func (m *Manager) FreezeWith(ctx context.Context, clusterName string, opts FreezeOptions) (FreezeState, error) {
	cl, ok := m.Get(clusterName)
	if !ok || cl.Store == nil {
		return FreezeState{}, fmt.Errorf("cluster %q not available", clusterName)
	}
	if m.FreezeOf(cl.Config.Name).Active {
		return FreezeState{}, ErrAlreadyFrozen
	}
	fs := FreezeState{
		Active:     true,
		Reason:     cmp.Or(strings.TrimSpace(opts.Reason), "Maintenance freeze"),
		By:         cmp.Or(opts.By, "operator"),
		Since:      time.Now().UTC().Truncate(time.Second),
		ExpiresAt:  opts.ExpiresAt.UTC(),
		Namespaces: opts.Namespaces,
		Window:     opts.Window,
	}
	if opts.Duration > 0 {
		fs.ExpiresAt = fs.Since.Add(opts.Duration)
	}
	raw, err := json.Marshal(FreezeMeta{Reason: fs.Reason, By: fs.By, Since: fs.Since, ExpiresAt: fs.ExpiresAt, Namespaces: fs.Namespaces, Window: fs.Window})
	if err != nil {
		return FreezeState{}, err
	}

	targets, freezeErr := m.FreezeTargets(ctx, clusterName, opts.Namespaces)
	if freezeErr != nil {
		return FreezeState{}, freezeErr
	}
	for _, target := range targets {
		id, path, _ := strings.Cut(target, "/")
		ns, name, _ := strings.Cut(path, "/")
		k, _ := flux.KindByID(id)
		if err := cl.Store.SetFrozen(ctx, k, ns, name, string(raw)); err != nil {
			freezeErr = fmt.Errorf("suspending %s %s/%s: %w", k.GVK.Kind, ns, name, err)
			break
		}
		fs.Targets = append(fs.Targets, target)
	}
	// Record the freeze even when it failed part way: the objects it did
	// suspend must still be resumed by Unfreeze.
	if freezeErr == nil || len(fs.Targets) > 0 {
		m.mu.Lock()
		m.freezes[cl.Config.Name] = fs
		m.mu.Unlock()
	}
	if m.broker != nil {
		m.broker.Notify(store.TopicChanged, "kustomizations", "helmreleases")
	}
	return fs, freezeErr
}

// Unfreeze resumes all objects still suspended by the freeze on clusterName:
// every object carrying the freeze annotation, which covers freezes made
// before this process started.
func (m *Manager) Unfreeze(ctx context.Context, clusterName string) (int, error) {
	cl, ok := m.Get(clusterName)
	if !ok || cl.Store == nil {
		return 0, fmt.Errorf("cluster %q not available", clusterName)
	}
	name := cl.Config.Name
	fs := m.FreezeOf(name)
	targets := m.UnfreezeTargets(ctx, cl)
	resumed := 0
	var errs []error
	var remaining []string
	for _, t := range targets {
		parts := strings.SplitN(t, "/", 3)
		if len(parts) != 3 {
			continue
		}
		k, ok := flux.KindByID(parts[0])
		if !ok {
			continue
		}
		err := cl.Store.SetFrozen(ctx, k, parts[1], parts[2], "")
		switch {
		case err == nil:
			resumed++
		case apierrors.IsNotFound(err): // deleted while frozen
		default:
			errs = append(errs, fmt.Errorf("resuming %s: %w", t, err))
			remaining = append(remaining, t)
		}
	}

	m.mu.Lock()
	if len(remaining) == 0 {
		delete(m.freezes, name)
	} else {
		fs.Targets = remaining
		m.freezes[name] = fs
	}
	m.mu.Unlock()
	if m.broker != nil {
		m.broker.Notify(store.TopicChanged, "kustomizations", "helmreleases")
	}
	return resumed, errors.Join(errs...)
}

// FreezeOf returns the current freeze state for clusterName, synced live from
// the cluster's informer cache so freezes or unfreezes made by other replicas
// are visible immediately.
func (m *Manager) FreezeOf(clusterName string) FreezeState {
	m.syncFreezeCluster(context.Background(), clusterName)
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.freezes[clusterName]
}

// syncAllFreezes refreshes every cluster's freeze state from its informer cache.
func (m *Manager) syncAllFreezes(ctx context.Context) {
	m.mu.RLock()
	list := make([]*Cluster, 0, len(m.order))
	for _, name := range m.order {
		if cl := m.clusters[name]; cl.Store != nil {
			list = append(list, cl)
		}
	}
	m.mu.RUnlock()
	for _, cl := range list {
		m.syncFreeze(ctx, cl)
	}
}

// syncFreezeCluster refreshes one cluster's freeze state from its informer cache.
func (m *Manager) syncFreezeCluster(ctx context.Context, clusterName string) {
	cl, ok := m.Get(clusterName)
	if !ok || cl.Store == nil {
		return
	}
	m.syncFreeze(ctx, cl)
}

// syncFreeze rebuilds a cluster's freeze state from the freeze annotations in
// its informer cache (in-memory, no API calls). When another replica freezes or
// unfreezes the cluster, this replica observes the change immediately.
func (m *Manager) syncFreeze(ctx context.Context, cl *Cluster) {
	objs, synced, err := cl.Store.FrozenObjects(ctx)
	if err != nil || !synced {
		return
	}
	name := cl.Config.Name
	if len(objs) > 0 {
		fs := freezeFromObjects(objs)
		m.mu.Lock()
		prev := m.freezes[name]
		m.freezes[name] = fs
		m.mu.Unlock()
		if !prev.Active {
			m.log.Info("restored freeze from cluster", "cluster", name, "objects", len(fs.Targets), "reason", fs.Reason)
		}
		return
	}
	m.mu.Lock()
	if prev, ok := m.freezes[name]; ok && prev.Active && len(prev.Targets) > 0 {
		// All annotated targets were unfrozen (by another replica or manually).
		// Zero-target freezes (clusters with no freezable objects) stay active
		// until Unfreeze or expiry.
		delete(m.freezes, name)
	}
	m.mu.Unlock()
}

// freezeFromObjects rebuilds a FreezeState from the annotated objects.
func freezeFromObjects(objs []store.FrozenObject) FreezeState {
	if len(objs) == 0 {
		return FreezeState{}
	}
	fs := FreezeState{Active: true}
	for _, o := range objs {
		fs.Targets = append(fs.Targets, o.KindID+"/"+o.Namespace+"/"+o.Name)
		var fm FreezeMeta
		if json.Unmarshal([]byte(o.Meta), &fm) != nil {
			continue
		}
		if fs.Since.IsZero() || (!fm.Since.IsZero() && fm.Since.Before(fs.Since)) {
			fs.Reason, fs.By, fs.Since, fs.ExpiresAt = fm.Reason, fm.By, fm.Since, fm.ExpiresAt
			fs.Namespaces, fs.Window = fm.Namespaces, fm.Window
		}
	}
	fs.Reason = cmp.Or(fs.Reason, "Maintenance freeze")
	fs.By = cmp.Or(fs.By, "unknown")
	slices.Sort(fs.Targets)
	return fs
}

// WatchFreezes refreshes freeze state from the clusters and expires timed
// freeze windows until ctx is cancelled. In multi-replica deployments, run this
// under leader election so only one replica unfreezes expired windows.
func (m *Manager) WatchFreezes(ctx context.Context) { m.freezeLoop(ctx) }

func (m *Manager) freezeLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.expireFreezes(ctx, now)
		}
	}
}

func (m *Manager) expireFreezes(ctx context.Context, now time.Time) {
	m.syncAllFreezes(ctx)
	type expiredFreeze struct {
		name, tier string
		prev       FreezeState
	}
	var expired []expiredFreeze
	m.mu.RLock()
	for name, fs := range m.freezes {
		if fs.Active && !fs.ExpiresAt.IsZero() && now.After(fs.ExpiresAt) {
			tier := ""
			if cl := m.clusters[name]; cl != nil {
				tier = cl.Config.Tier
			}
			expired = append(expired, expiredFreeze{name: name, tier: tier, prev: fs})
		}
	}
	m.mu.RUnlock()
	for _, ex := range expired {
		n, err := m.Unfreeze(ctx, ex.name)
		m.log.Info("freeze window expired", "cluster", ex.name, "resumed", n, "err", err)
		if m.OnFreezeExpired != nil {
			m.OnFreezeExpired(ex.name, ex.tier, ex.prev, n, err)
		}
	}
}

// discoveredOrder is a discovered cluster's column: the fluxcd-ui/order
// annotation, or else after the configured clusters in discovery order.
func discoveredOrder(annotation string, i int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(annotation)); err == nil && n > 0 {
		return n
	}
	return 100 + i
}

func normalizeConfig(cfg *ClusterConfig) {
	if cfg.Name == "" {
		cfg.Name = "default"
	}
	if cfg.DisplayName == "" {
		cfg.DisplayName = cfg.Name
	}
	if cfg.Tier == "" {
		cfg.Tier = inferTier(cfg.Name)
	}
	if cfg.Order == 0 {
		switch strings.ToLower(cfg.Tier) {
		case "dev", "development":
			cfg.Order = 1
		case "staging", "stage", "qa":
			cfg.Order = 2
		case "prod", "production":
			cfg.Order = 3
		default:
			cfg.Order = 10
		}
	}
	if cfg.FluxNamespace == "" {
		cfg.FluxNamespace = "flux-system"
	}
	if cfg.OCITag == "" {
		cfg.OCITag = cfg.Tier
	}
}

func inferTier(name string) string {
	l := strings.ToLower(name)
	switch {
	case strings.Contains(l, "prod"):
		return "prod"
	case strings.Contains(l, "stag") || strings.Contains(l, "qa") || strings.Contains(l, "pre"):
		return "staging"
	case strings.Contains(l, "dev") || strings.Contains(l, "local"):
		return "dev"
	default:
		return "dev"
	}
}

func buildRESTConfig(cfg ClusterConfig) (*rest.Config, error) {
	if cfg.InCluster {
		return rest.InClusterConfig()
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if cfg.Kubeconfig != "" {
		rules.ExplicitPath = cfg.Kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if cfg.Context != "" {
		overrides.CurrentContext = cfg.Context
	}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
}
