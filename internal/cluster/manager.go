// Package cluster manages one or more Kubernetes clusters (multi-cluster hub
// mode), per-cluster environment metadata (dev/staging/prod), and deployment
// freeze windows.
package cluster

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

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
	Tier          string `json:"tier,omitempty" yaml:"tier,omitempty"`           // dev, staging, prod
	Order         int    `json:"order,omitempty" yaml:"order,omitempty"`         // promotion column order
	Kubeconfig    string `json:"kubeconfig,omitempty" yaml:"kubeconfig,omitempty"`
	Context       string `json:"context,omitempty" yaml:"context,omitempty"`
	InCluster     bool   `json:"inCluster,omitempty" yaml:"inCluster,omitempty"`
	FluxNamespace string `json:"fluxNamespace,omitempty" yaml:"fluxNamespace,omitempty"`
	// Promotion metadata for OCI + SemVer and GitOps PR workflows.
	OCITag     string `json:"ociTag,omitempty" yaml:"ociTag,omitempty"`         // e.g. dev, staging, prod
	GitRepo    string `json:"gitRepo,omitempty" yaml:"gitRepo,omitempty"`       // e.g. org/fleet-infra
	GitBranch  string `json:"gitBranch,omitempty" yaml:"gitBranch,omitempty"`   // e.g. main
	GitPath    string `json:"gitPath,omitempty" yaml:"gitPath,omitempty"`       // e.g. clusters/prod
}

// FreezeState tracks an active deployment freeze on a cluster/environment.
type FreezeState struct {
	Active    bool
	Reason    string
	By        string
	Since     time.Time
	ExpiresAt time.Time // zero means manual unfreeze
	Targets   []string  // Flux objects suspended by this freeze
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
		name := cmp.Or(sec.Annotations["fluxcd-ui/cluster-name"], sec.Name)
		tier := cmp.Or(sec.Annotations["fluxcd-ui/tier"], inferTier(name))
		cfgs = append(cfgs, ClusterConfig{
			Name:          name,
			DisplayName:   cmp.Or(sec.Annotations["fluxcd-ui/display-name"], name),
			Tier:          tier,
			Order:         100 + i,
			FluxNamespace: cmp.Or(sec.Annotations["fluxcd-ui/flux-namespace"], defaultFluxNS),
			OCITag:        cmp.Or(sec.Annotations["fluxcd-ui/oci-tag"], tier),
			GitRepo:       sec.Annotations["fluxcd-ui/git-repo"],
			GitBranch:     sec.Annotations["fluxcd-ui/git-branch"],
			GitPath:       sec.Annotations["fluxcd-ui/git-path"],
		})
		restCfgs = append(restCfgs, rc)
	}
	return cfgs, restCfgs, nil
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

// Start launches all cluster informers and the freeze auto-expiry loop.
func (m *Manager) Start(ctx context.Context) error {
	go m.freezeLoop(ctx)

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
		}
		if cl.Err != nil {
			info.Err = cl.Err.Error()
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

// Freeze suspends all active Kustomizations and HelmReleases in clusterName and
// records the freeze metadata + optional auto-expiry timer.
func (m *Manager) Freeze(ctx context.Context, clusterName, reason, user string, duration time.Duration) (FreezeState, error) {
	cl, ok := m.Get(clusterName)
	if !ok || cl.Store == nil {
		return FreezeState{}, fmt.Errorf("cluster %q not available", clusterName)
	}
	var targets []string
	for _, id := range []string{"kustomizations", "helmreleases"} {
		k, ok := flux.KindByID(id)
		if !ok || !cl.Store.State(id).Synced {
			continue
		}
		rows, err := cl.Store.List(ctx, k)
		if err != nil {
			return FreezeState{}, err
		}
		for _, r := range rows {
			if r.Status.State == flux.StateSuspended {
				continue
			}
			if err := cl.Store.SetSuspended(ctx, k, r.Namespace, r.Name, true); err != nil {
				return FreezeState{}, fmt.Errorf("suspending %s %s/%s: %w", k.GVK.Kind, r.Namespace, r.Name, err)
			}
			targets = append(targets, id+"/"+r.Namespace+"/"+r.Name)
		}
	}
	fs := FreezeState{
		Active:  true,
		Reason:  cmp.Or(strings.TrimSpace(reason), "Maintenance freeze"),
		By:      cmp.Or(user, "operator"),
		Since:   time.Now().UTC(),
		Targets: targets,
	}
	if duration > 0 {
		fs.ExpiresAt = fs.Since.Add(duration)
	}
	m.mu.Lock()
	m.freezes[cl.Config.Name] = fs
	m.mu.Unlock()
	if m.broker != nil {
		m.broker.Notify(store.TopicChanged, "kustomizations", "helmreleases")
	}
	return fs, nil
}

// Unfreeze resumes all objects suspended by the active freeze on clusterName.
func (m *Manager) Unfreeze(ctx context.Context, clusterName string) (int, error) {
	cl, ok := m.Get(clusterName)
	if !ok || cl.Store == nil {
		return 0, fmt.Errorf("cluster %q not available", clusterName)
	}
	m.mu.Lock()
	fs := m.freezes[cl.Config.Name]
	delete(m.freezes, cl.Config.Name)
	m.mu.Unlock()

	resumed := 0
	for _, t := range fs.Targets {
		parts := strings.SplitN(t, "/", 3)
		if len(parts) != 3 {
			continue
		}
		k, ok := flux.KindByID(parts[0])
		if !ok {
			continue
		}
		if err := cl.Store.SetSuspended(ctx, k, parts[1], parts[2], false); err != nil {
			return resumed, err
		}
		resumed++
	}
	if m.broker != nil {
		m.broker.Notify(store.TopicChanged, "kustomizations", "helmreleases")
	}
	return resumed, nil
}

// FreezeOf returns the current freeze state for clusterName.
func (m *Manager) FreezeOf(clusterName string) FreezeState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.freezes[clusterName]
}

func (m *Manager) freezeLoop(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			var expired []string
			m.mu.RLock()
			for name, fs := range m.freezes {
				if fs.Active && !fs.ExpiresAt.IsZero() && now.After(fs.ExpiresAt) {
					expired = append(expired, name)
				}
			}
			m.mu.RUnlock()
			for _, name := range expired {
				n, err := m.Unfreeze(ctx, name)
				m.log.Info("freeze window expired", "cluster", name, "resumed", n, "err", err)
			}
		}
	}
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
