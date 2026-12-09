// Package store serves Flux objects from an informer-backed cache and
// publishes change notifications for live updates.
package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/jaredpricedev/fluxcd-ui/internal/artifact"
	"github.com/jaredpricedev/fluxcd-ui/internal/diff"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// TopicChanged is published, in addition to the kind's ID, whenever any
// object changes.
const TopicChanged = "changed"

// KindState reports whether objects of a kind can be listed.
type KindState struct {
	Installed bool                    // the CRD version is served by the cluster
	Synced    bool                    // the informer has completed its initial list
	GVK       schema.GroupVersionKind // discovered GVK on this cluster
	Err       error                   // last watch error while not synced
}

// Store reads Flux objects from a client.Reader, normally an informer cache,
// and writes them (actions) through a direct client.
type Store struct {
	reader client.Reader
	writer client.Client
	cache  cache.Cache     // nil when built with New
	events *eventInformers // nil when built with New
	// clientset reads controller pod logs in fluxNamespace; nil when built
	// with New.
	clientset     kubernetes.Interface
	fluxNamespace string
	health        healthCache // computed health of managed objects
	differ        *diff.Differ
	artifacts     *artifact.Fetcher
	artifactCache *artifact.Cache // extracted artifacts, for browsing
	broker        *Broker
	log           *slog.Logger

	mu           sync.RWMutex
	states       map[string]*KindState
	watchErr     error
	watchErrAt   time.Time
	lastWatchLog time.Time

	// afterPatch, when set, runs after each successful write: demo mode
	// uses it to play the Flux controllers' part.
	afterPatch func(ctx context.Context, c client.Client, ref ObjectRef)
}

// OnPatch registers fn to run after every successful patch of a Flux object.
// It is meant for demo mode, which has no controllers to react to changes.
func (s *Store) OnPatch(fn func(ctx context.Context, c client.Client, ref ObjectRef)) {
	s.afterPatch = fn
}

// New returns a Store reading from and writing to c, with the given kinds
// installed and already synced. It is meant for tests.
func New(c client.Client, broker *Broker, installed ...string) *Store {
	s := &Store{reader: c, writer: c, broker: broker, log: slog.Default(), states: map[string]*KindState{}}
	s.artifacts = artifact.NewFetcher(http.DefaultClient, nil)
	s.differ = diff.New(c, c, s.artifacts, "")
	s.artifactCache = artifact.NewCache(s.artifacts, "")
	for _, k := range flux.Kinds {
		s.states[k.ID] = &KindState{GVK: k.GVK}
	}
	for _, id := range installed {
		if k, ok := flux.KindByID(id); ok {
			s.states[id] = &KindState{Installed: true, Synced: true, GVK: k.GVK}
		} else {
			s.states[id] = &KindState{Installed: true, Synced: true}
		}
	}
	return s
}

// NewForCluster discovers which Flux kinds the cluster serves and prepares an
// informer cache for them. Call Start to run it. fluxNamespace is where the
// Flux controllers run, for their logs.
func NewForCluster(cfg *rest.Config, broker *Broker, fluxNamespace string, log *slog.Logger) (*Store, error) {
	scheme, err := flux.NewScheme()
	if err != nil {
		return nil, err
	}
	installed, err := discoverInstalled(cfg)
	if err != nil {
		return nil, err
	}

	s := &Store{broker: broker, log: log, fluxNamespace: fluxNamespace, states: map[string]*KindState{}}
	for _, k := range flux.Kinds {
		gvk, ok := installed[k.ID]
		s.states[k.ID] = &KindState{Installed: ok, GVK: cmp.Or(gvk, k.GVK)}
		if !ok && !k.Optional {
			log.Warn("kind not served by the cluster, skipping", "kind", k.GVK.String())
		}
	}

	ociObj := client.Object(&sourcev1.OCIRepository{})
	if gvk, ok := installed["ocirepositories"]; ok {
		if k, ok := flux.KindByID("ocirepositories"); ok {
			ociObj = k.NewObjectFor(gvk)
		}
	}
	c, err := cache.New(cfg, cache.Options{
		Scheme:           scheme,
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			// Preserve ManagedFields on OCIRepository so freeze-gate can warn
			// when kustomize-controller or flux-operator owns spec.suspend.
			// ObjectYAML still strips ManagedFields before rendering.
			ociObj: {
				Transform: func(obj any) (any, error) { return obj, nil },
			},
		},
		DefaultWatchErrorHandler: s.onWatchError,
	})
	if err != nil {
		return nil, fmt.Errorf("creating cache: %w", err)
	}
	s.cache, s.reader = c, c

	// Writes bypass the cache, so that they are never based on stale objects.
	if s.writer, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		return nil, fmt.Errorf("creating client: %w", err)
	}

	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("creating clientset: %w", err)
	}
	s.clientset = cs

	// In the cluster, artifacts are fetched from source-controller like
	// kustomize-controller does; outside of it, through the API server.
	hc, rewrite := &http.Client{Timeout: time.Minute}, (func(string) (string, error))(nil)
	if os.Getenv("KUBERNETES_SERVICE_HOST") == "" {
		if hc, err = rest.HTTPClientFor(cfg); err != nil {
			return nil, fmt.Errorf("creating HTTP client: %w", err)
		}
		rewrite = func(u string) (string, error) { return artifact.ProxyURL(cfg.Host, u) }
	}
	s.artifacts = artifact.NewFetcher(hc, rewrite)
	s.differ = diff.New(s.reader, s.writer, s.artifacts, "")
	s.artifactCache = artifact.NewCache(s.artifacts, "")
	var groupVersions []string
	for _, k := range flux.Kinds {
		if gvk, ok := installed[k.ID]; ok {
			gv := gvk.GroupVersion().String()
			if !slices.Contains(groupVersions, gv) {
				groupVersions = append(groupVersions, gv)
			}
		}
	}
	if s.events, err = newEventInformers(cs, groupVersions, func() {
		s.SetWatchError(nil)
		broker.Notify(TopicEvents)
	}, s.onWatchError); err != nil {
		return nil, fmt.Errorf("creating event informers: %w", err)
	}
	return s, nil
}

// Start registers informers for the installed kinds and runs the cache until
// ctx is cancelled.
func (s *Store) Start(ctx context.Context) error {
	for _, k := range flux.Kinds {
		st := s.State(k.ID)
		if !st.Installed {
			continue
		}
		inf, err := s.cache.GetInformer(ctx, k.NewObjectFor(st.GVK), cache.BlockUntilSynced(false))
		if err != nil {
			return fmt.Errorf("getting informer for %s: %w", k.ID, err)
		}
		if _, err := inf.AddEventHandler(s.eventHandler(k)); err != nil {
			return fmt.Errorf("adding event handler for %s: %w", k.ID, err)
		}
		go s.waitForSync(ctx, k, inf)
	}
	s.events.start(ctx)
	if s.clientset != nil {
		go s.probeLoop(ctx)
	}
	return s.cache.Start(ctx)
}

// State returns the state of the kind with the given ID.
func (s *Store) State(id string) KindState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if st, ok := s.states[id]; ok {
		return *st
	}
	return KindState{}
}

const (
	healthProbeInterval = 10 * time.Second
	healthProbeTimeout  = 3 * time.Second
	watchLogInterval    = time.Minute
)

// probeLoop periodically probes the cluster API server (/version with a 3s
// context timeout) so outages that client-go's reflector hides—connection
// refused retries and dropped-packet partitions—are detected within seconds.
func (s *Store) probeLoop(ctx context.Context) {
	ticker := time.NewTicker(healthProbeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = s.probeHealth(ctx)
		}
	}
}

func (s *Store) probeHealth(ctx context.Context) error {
	if s.clientset == nil {
		return nil
	}
	rc := s.clientset.Discovery().RESTClient()
	var perr error
	if rc != nil {
		probeCtx, cancel := context.WithTimeout(ctx, healthProbeTimeout)
		perr = rc.Get().AbsPath("/version").Do(probeCtx).Error()
		cancel()
	} else {
		_, perr = s.clientset.Discovery().ServerVersion()
	}
	now := time.Now()
	s.mu.Lock()
	prev := s.watchErr
	if perr == nil {
		s.watchErr = nil
		s.watchErrAt = time.Time{}
		s.lastWatchLog = time.Time{}
	} else {
		s.watchErr = perr
		s.watchErrAt = now
	}
	logNow := perr != nil && (prev == nil || now.Sub(s.lastWatchLog) >= watchLogInterval)
	if logNow {
		s.lastWatchLog = now
	}
	s.mu.Unlock()
	if perr == nil && prev != nil {
		s.log.Info("cluster API server reachable again")
	} else if logNow {
		s.log.Warn("cluster health probe failed", "err", ShortWatchErr(perr))
	}
	return perr
}

// ShortWatchErr summarizes a cluster transport error concisely for UI banners
// and audit logs without leaking verbose URL/transport internals.
func ShortWatchErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "connection refused"):
		return "API server connection refused"
	case strings.Contains(low, "deadline exceeded") || strings.Contains(low, "i/o timeout"):
		return "API server timed out"
	case strings.Contains(low, "no route to host") || strings.Contains(low, "network is unreachable") || strings.Contains(low, "host is unreachable"):
		return "API server host unreachable"
	case strings.Contains(low, "no such host"):
		return "API server DNS lookup failed"
	case len(msg) > 120:
		return msg[:117] + "..."
	default:
		return msg
	}
}

// WatchErr returns the latest cluster watch/probe error without blocking on
// I/O, or nil when the cluster is healthy.
func (s *Store) WatchErr() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.watchErr
}

// CheckWatchHealth reports whether this cluster's API server and informer
// watches are healthy. When a watch error was recorded more than 10s ago and a
// clientset is available, it runs an immediate 3s probe so recovery is noticed
// promptly.
func (s *Store) CheckWatchHealth(ctx context.Context) error {
	s.mu.RLock()
	err, at := s.watchErr, s.watchErrAt
	s.mu.RUnlock()
	if err == nil {
		return nil
	}
	if time.Since(at) < healthProbeInterval || s.clientset == nil {
		return err
	}
	return s.probeHealth(ctx)
}

// SetWatchError records (or clears, when err == nil) a cluster watch error.
// Used by onWatchError and tests simulating an unreachable cluster API server.
func (s *Store) SetWatchError(err error) {
	s.mu.Lock()
	s.watchErr = err
	if err != nil {
		s.watchErrAt = time.Now()
	} else {
		s.watchErrAt = time.Time{}
	}
	s.mu.Unlock()
}

// Ready reports whether every installed kind has either synced or reported a
// watch error, so that the UI can show either its objects or what went wrong.
func (s *Store) Ready() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, st := range s.states {
		if st.Installed && !st.Synced && st.Err == nil {
			return false
		}
	}
	return true
}

// List returns the rows of all objects of kind k, sorted by namespace and name,
// with the state of the sources they name.
func (s *Store) List(ctx context.Context, k flux.Kind) ([]flux.Row, error) {
	rows, err := s.rows(ctx, k)
	if err != nil {
		return nil, err
	}
	s.resolveSources(ctx, rows)
	slices.SortFunc(rows, func(a, b flux.Row) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	return rows, nil
}

func (s *Store) rows(ctx context.Context, k flux.Kind) ([]flux.Row, error) {
	list := k.NewListFor(s.State(k.ID).GVK)
	// Objects are only read, never mutated, so skip the cache's deep copy.
	if err := s.reader.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	return k.Rows(list)
}

// resolveSources fills in the state of the sources that rows name. Sources of
// a kind that is not watched, or not synced yet, are left unchecked.
func (s *Store) resolveSources(ctx context.Context, rows []flux.Row) {
	byKind := map[string]map[client.ObjectKey]flux.Status{}
	for _, row := range rows {
		for _, cell := range row.Cells {
			src := cell.Source
			if src == nil {
				continue
			}
			statuses, listed := byKind[src.Kind]
			if !listed {
				statuses = s.sourceStatuses(ctx, src.Kind)
				byKind[src.Kind] = statuses
			}
			if statuses == nil {
				continue
			}
			src.Checked = true
			src.Status, src.Found = statuses[client.ObjectKey{Namespace: src.Namespace, Name: src.Name}]
		}
	}
}

// sourceStatuses returns the status of every object of a source kind, or nil
// when that kind is not watched or not synced yet.
func (s *Store) sourceStatuses(ctx context.Context, kind string) map[client.ObjectKey]flux.Status {
	k, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, kind)
	if !ok || !s.State(k.ID).Synced {
		return nil
	}
	rows, err := s.rows(ctx, k)
	if err != nil {
		s.log.Debug("listing sources", "kind", k.ID, "err", err)
		return nil
	}
	statuses := make(map[client.ObjectKey]flux.Status, len(rows))
	for _, r := range rows {
		statuses[client.ObjectKey{Namespace: r.Namespace, Name: r.Name}] = r.Status
	}
	return statuses
}

// Get returns the detail of one object. A missing object yields an error
// satisfying apierrors.IsNotFound.
func (s *Store) Get(ctx context.Context, k flux.Kind, namespace, name string) (flux.Detail, error) {
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return flux.Detail{}, err
	}
	return k.Describe(obj), nil
}

func (s *Store) eventHandler(k flux.Kind) toolscache.ResourceEventHandler {
	notify := func(stateChanged bool) {
		s.SetWatchError(nil)
		s.broker.Notify(k.ID, TopicChanged)
		if stateChanged { // rows naming the object as their source show its state
			s.broker.Notify(k.UsedBy...)
		}
	}
	return toolscache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(_ any, isInInitialList bool) {
			if !isInInitialList { // the initial list is announced once synced
				notify(true)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			o, ok1 := oldObj.(client.Object)
			n, ok2 := newObj.(client.Object)
			if !ok1 || !ok2 {
				notify(true)
				return
			}
			if o.GetResourceVersion() == n.GetResourceVersion() {
				return // periodic resync, nothing changed
			}
			notify(len(k.UsedBy) > 0 && k.Describe(o).Status != k.Describe(n).Status)
		},
		DeleteFunc: func(any) { notify(true) },
	}
}

func (s *Store) waitForSync(ctx context.Context, k flux.Kind, inf cache.Informer) {
	if !toolscache.WaitForCacheSync(ctx.Done(), inf.HasSynced) {
		return
	}
	s.mu.Lock()
	s.states[k.ID].Synced = true
	s.states[k.ID].Err = nil
	s.mu.Unlock()
	s.log.Info("cache synced", "kind", k.ID)
	s.broker.Notify(k.ID, TopicChanged)
	s.broker.Notify(k.UsedBy...) // their rows can now show these sources' state
}

// onWatchError records list/watch failures (typically missing RBAC or an
// unreachable API server) against both the kind and the cluster store, logging
// rate-limited warnings with the store's cluster-scoped logger.
func (s *Store) onWatchError(ctx context.Context, r *toolscache.Reflector, err error) {
	now := time.Now()
	desc := r.TypeDescription()
	kindID := desc
	var matched *flux.Kind
	for i := range flux.Kinds {
		if strings.HasSuffix(desc, "."+flux.Kinds[i].GVK.Kind) {
			matched = &flux.Kinds[i]
			kindID = matched.ID
			break
		}
	}
	s.mu.Lock()
	var notify bool
	if matched != nil {
		st := s.states[matched.ID]
		notify = !st.Synced && st.Err == nil
		if !st.Synced {
			st.Err = err
		}
	}
	prev := s.watchErr
	s.watchErr = err
	s.watchErrAt = now
	logNow := prev == nil || now.Sub(s.lastWatchLog) >= watchLogInterval
	if logNow {
		s.lastWatchLog = now
	}
	s.mu.Unlock()
	if logNow {
		s.log.Warn("cluster watch error", "kind", kindID, "err", ShortWatchErr(err))
	}
	if notify && matched != nil {
		s.broker.Notify(matched.ID, TopicChanged)
	}
}

// discoverInstalled reports, per kind ID, the GroupVersionKind the cluster serves.
func discoverInstalled(cfg *rest.Config) (map[string]schema.GroupVersionKind, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("creating discovery client: %w", err)
	}
	kindsByGV := map[schema.GroupVersion]map[string]bool{}
	loadGV := func(gv schema.GroupVersion) (map[string]bool, error) {
		if kinds, ok := kindsByGV[gv]; ok {
			return kinds, nil
		}
		kinds := map[string]bool{}
		res, err := dc.ServerResourcesForGroupVersion(gv.String())
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("discovering %s: %w", gv, err)
		default:
			for _, r := range res.APIResources {
				kinds[r.Kind] = true
			}
		}
		kindsByGV[gv] = kinds
		return kinds, nil
	}

	installed := map[string]schema.GroupVersionKind{}
	for _, k := range flux.Kinds {
		versions := append([]string{k.GVK.Version}, k.FallbackVersions...)
		for _, v := range versions {
			gvk := schema.GroupVersionKind{Group: k.GVK.Group, Version: v, Kind: k.GVK.Kind}
			kinds, err := loadGV(gvk.GroupVersion())
			if err != nil {
				return nil, err
			}
			if kinds[gvk.Kind] {
				installed[k.ID] = gvk
				break
			}
		}
	}
	return installed, nil
}

// ObjectYAML returns an object as YAML, as kubectl get -o yaml shows it,
// without its managed fields.
func (s *Store) ObjectYAML(ctx context.Context, k flux.Kind, namespace, name string) (string, error) {
	gvk := cmp.Or(s.State(k.ID).GVK, k.GVK)
	obj := k.NewObjectFor(gvk) // the reader fills in a copy: it can be modified
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return "", err
	}
	// Typed objects read from the cache lack their apiVersion and kind.
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	obj.SetManagedFields(nil) // the cache strips them, a direct client does not
	y, err := yaml.Marshal(obj)
	if err != nil {
		return "", fmt.Errorf("encoding %s %s/%s: %w", k.GVK.Kind, namespace, name, err)
	}
	return string(y), nil
}

// DiffKustomization compares what a Kustomization's source would apply with
// the cluster.
func (s *Store) DiffKustomization(ctx context.Context, namespace, name string) (*diff.Result, error) {
	return s.differ.Kustomization(ctx, namespace, name)
}

// SourceArtifact returns the artifact a source object holds.
func (s *Store) SourceArtifact(ctx context.Context, k flux.Kind, namespace, name string) (*meta.Artifact, error) {
	obj := k.NewObject()
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return nil, err
	}
	a := artifact.Of(obj)
	if a == nil {
		return nil, errors.New(k.GVK.Kind + " " + namespace + "/" + name + " has no artifact")
	}
	return a, nil
}

// ArtifactFiles lists the files of a source's artifact.
func (s *Store) ArtifactFiles(ctx context.Context, k flux.Kind, namespace, name string) (*meta.Artifact, []artifact.File, error) {
	a, err := s.SourceArtifact(ctx, k, namespace, name)
	if err != nil {
		return nil, nil, err
	}
	files, err := s.artifactCache.Files(ctx, a)
	return a, files, err
}

// ArtifactFile returns one file of a source's artifact.
func (s *Store) ArtifactFile(ctx context.Context, k flux.Kind, namespace, name, path string) (*artifact.Content, error) {
	a, err := s.SourceArtifact(ctx, k, namespace, name)
	if err != nil {
		return nil, err
	}
	return s.artifactCache.Read(ctx, a, path)
}

// Close releases the store's temporary files.
func (s *Store) Close() {
	s.artifactCache.Close()
}
