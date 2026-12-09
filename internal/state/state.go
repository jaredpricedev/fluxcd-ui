// Package state keeps fluxcd-ui's own durable records (audit trail,
// promotion requests, rollouts, deployment history): in ConfigMaps of the
// namespace fluxcd-ui runs in, so that they survive restarts and are shared
// by every replica, or in memory for demo mode and tests.
package state

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	// ErrNotFound is returned by Get for a key that has no record.
	ErrNotFound = errors.New("state record not found")
	// ErrConflict is returned by Put when the record changed since it was
	// read (or, when creating, already exists).
	ErrConflict = errors.New("state record changed concurrently")
)

// Record is one stored document.
type Record struct {
	Key     string
	Data    []byte
	Version string // opaque; "" for a record not yet stored
}

// Store persists small documents by key. Keys are "group/name" paths, such
// as "requests/abc123"; List lists one group.
type Store interface {
	Get(ctx context.Context, key string) (Record, error)
	// Put writes data under key. version must be the Version of the record
	// read, or "" to create it; a stale version returns ErrConflict.
	Put(ctx context.Context, key string, data []byte, version string) (string, error)
	// List returns the records whose key starts with prefix + "/".
	List(ctx context.Context, prefix string) ([]Record, error)
	Delete(ctx context.Context, key string) error
	// Durable reports whether records outlive the process.
	Durable() bool
}

// Update reads key, lets fn compute its new content and writes it, retrying
// when another writer got there first. fn receives nil for a missing record
// and returns write=false to leave the record unchanged.
func Update(ctx context.Context, s Store, key string, fn func(old []byte) (data []byte, write bool, err error)) error {
	for attempt := 0; ; attempt++ {
		rec, err := s.Get(ctx, key)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		data, write, err := fn(rec.Data)
		if err != nil || !write {
			return err
		}
		_, err = s.Put(ctx, key, data, rec.Version)
		if !errors.Is(err, ErrConflict) || attempt >= 8 {
			return err
		}
	}
}

// GetJSON decodes the record under key into v.
func GetJSON(ctx context.Context, s Store, key string, v any) (string, error) {
	rec, err := s.Get(ctx, key)
	if err != nil {
		return "", err
	}
	if err := json.Unmarshal(rec.Data, v); err != nil {
		return "", fmt.Errorf("decoding state %s: %w", key, err)
	}
	return rec.Version, nil
}

// UpdateJSON is Update for a JSON document of type T.
func UpdateJSON[T any](ctx context.Context, s Store, key string, fn func(v *T, exists bool) (write bool, err error)) error {
	return Update(ctx, s, key, func(old []byte) ([]byte, bool, error) {
		var v T
		exists := old != nil
		if exists {
			if err := json.Unmarshal(old, &v); err != nil {
				return nil, false, fmt.Errorf("decoding state %s: %w", key, err)
			}
		}
		write, err := fn(&v, exists)
		if err != nil || !write {
			return nil, false, err
		}
		data, err := json.Marshal(v)
		return data, err == nil, err
	})
}

// --- In-memory store ---

// Memory is a Store kept in process memory.
type Memory struct {
	mu   sync.Mutex
	seq  int
	recs map[string]Record
}

// NewMemory returns an empty in-memory Store.
func NewMemory() *Memory { return &Memory{recs: map[string]Record{}} }

func (m *Memory) Durable() bool { return false }

func (m *Memory) Get(_ context.Context, key string) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.recs[key]
	if !ok {
		return Record{Key: key}, ErrNotFound
	}
	r.Data = slices.Clone(r.Data)
	return r, nil
}

func (m *Memory) Put(_ context.Context, key string, data []byte, version string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.recs[key]; ok != (version != "") || (ok && cur.Version != version) {
		return "", ErrConflict
	}
	m.seq++
	v := strconv.Itoa(m.seq)
	m.recs[key] = Record{Key: key, Data: slices.Clone(data), Version: v}
	return v, nil
}

func (m *Memory) List(_ context.Context, prefix string) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Record
	for k, r := range m.recs {
		if strings.HasPrefix(k, prefix+"/") {
			r.Data = slices.Clone(r.Data)
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b Record) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

func (m *Memory) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.recs, key)
	return nil
}

// --- ConfigMap store ---

const (
	labelState  = "fluxcd-ui.jaredpricedev.io/state"
	labelGroup  = "fluxcd-ui.jaredpricedev.io/state-group"
	annotKey    = "fluxcd-ui.jaredpricedev.io/state-key"
	dataKey     = "data"
	namePrefix  = "fluxcd-ui-state-"
	maxNameBody = 200
)

// ConfigMaps stores each record in its own ConfigMap of one namespace. A
// ConfigMap holds at most 1 MiB, which callers keep well under.
type ConfigMaps struct {
	c         client.Client
	namespace string
}

// NewConfigMaps returns a Store writing ConfigMaps in namespace through c,
// which should be a direct (uncached) client.
func NewConfigMaps(c client.Client, namespace string) *ConfigMaps {
	return &ConfigMaps{c: c, namespace: namespace}
}

func (s *ConfigMaps) Durable() bool { return true }

// objectName maps a key to a valid ConfigMap name, hashing what does not fit.
func objectName(key string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(key) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '.':
			b.WriteRune(r)
		case r == '/':
			b.WriteByte('.')
		default:
			b.WriteByte('-')
		}
	}
	body := strings.Trim(b.String(), ".-")
	// Any lossy mapping (case, other characters, length) gets a hash suffix,
	// so that distinct keys never share a ConfigMap.
	if body != strings.ReplaceAll(key, "/", ".") || len(body) > maxNameBody {
		sum := sha256.Sum256([]byte(key))
		body = strings.Trim(body[:min(len(body), 40)], ".-") + "-" + hex.EncodeToString(sum[:8])
	}
	return namePrefix + body
}

func group(key string) string {
	g, _, _ := strings.Cut(key, "/")
	return objectName(g)[len(namePrefix):]
}

func (s *ConfigMaps) Get(ctx context.Context, key string) (Record, error) {
	cm := &corev1.ConfigMap{}
	err := s.c.Get(ctx, client.ObjectKey{Namespace: s.namespace, Name: objectName(key)}, cm)
	if apierrors.IsNotFound(err) {
		return Record{Key: key}, ErrNotFound
	}
	if err != nil {
		return Record{Key: key}, err
	}
	return Record{Key: key, Data: []byte(cm.Data[dataKey]), Version: cm.ResourceVersion}, nil
}

func (s *ConfigMaps) Put(ctx context.Context, key string, data []byte, version string) (string, error) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       s.namespace,
			Name:            objectName(key),
			ResourceVersion: version,
			Labels: map[string]string{
				labelState:                     "true",
				labelGroup:                     group(key),
				"app.kubernetes.io/managed-by": "fluxcd-ui",
			},
			Annotations: map[string]string{annotKey: key},
		},
		Data: map[string]string{dataKey: string(data)},
	}
	var err error
	if version == "" {
		err = s.c.Create(ctx, cm)
	} else {
		err = s.c.Update(ctx, cm)
	}
	switch {
	case apierrors.IsAlreadyExists(err), apierrors.IsConflict(err):
		return "", ErrConflict
	case err != nil:
		return "", fmt.Errorf("writing state %s: %w", key, err)
	}
	return cm.ResourceVersion, nil
}

func (s *ConfigMaps) List(ctx context.Context, prefix string) ([]Record, error) {
	var list corev1.ConfigMapList
	if err := s.c.List(ctx, &list, client.InNamespace(s.namespace),
		client.MatchingLabels{labelState: "true", labelGroup: group(prefix)}); err != nil {
		return nil, fmt.Errorf("listing state %s: %w", prefix, err)
	}
	var out []Record
	for _, cm := range list.Items {
		key := cm.Annotations[annotKey]
		if !strings.HasPrefix(key, prefix+"/") {
			continue
		}
		out = append(out, Record{Key: key, Data: []byte(cm.Data[dataKey]), Version: cm.ResourceVersion})
	}
	slices.SortFunc(out, func(a, b Record) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

func (s *ConfigMaps) Delete(ctx context.Context, key string) error {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: objectName(key)}}
	if err := s.c.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting state %s: %w", key, err)
	}
	return nil
}
