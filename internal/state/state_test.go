package state

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func stores(t *testing.T) map[string]Store {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return map[string]Store{
		"memory":     NewMemory(),
		"configmaps": NewConfigMaps(fake.NewClientBuilder().WithScheme(scheme).Build(), "fluxcd-ui"),
	}
}

func TestStores(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		t.Run(name, func(t *testing.T) {
			if _, err := s.Get(ctx, "requests/a"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Get missing = %v, want ErrNotFound", err)
			}
			v1, err := s.Put(ctx, "requests/a", []byte(`{"n":1}`), "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Put(ctx, "requests/a", []byte(`{"n":2}`), ""); !errors.Is(err, ErrConflict) {
				t.Fatalf("second create = %v, want ErrConflict", err)
			}
			if _, err := s.Put(ctx, "requests/a", []byte(`{"n":2}`), v1); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Put(ctx, "requests/a", []byte(`{"n":3}`), v1); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale update = %v, want ErrConflict", err)
			}
			if _, err := s.Put(ctx, "requests/B_Weird Key!", []byte(`{}`), ""); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Put(ctx, "audit/log", []byte(`[]`), ""); err != nil {
				t.Fatal(err)
			}
			recs, err := s.List(ctx, "requests")
			if err != nil {
				t.Fatal(err)
			}
			if len(recs) != 2 || recs[0].Key != "requests/B_Weird Key!" || recs[1].Key != "requests/a" {
				t.Fatalf("List = %+v", recs)
			}

			type doc struct{ N int }
			for range 3 {
				if err := UpdateJSON(ctx, s, "counters/x", func(d *doc, _ bool) (bool, error) { d.N++; return true, nil }); err != nil {
					t.Fatal(err)
				}
			}
			var d doc
			if _, err := GetJSON(ctx, s, "counters/x", &d); err != nil || d.N != 3 {
				t.Fatalf("counter = %d, %v", d.N, err)
			}
			if err := s.Delete(ctx, "requests/a"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Get(ctx, "requests/a"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("after delete = %v", err)
			}
		})
	}
}

func TestObjectName(t *testing.T) {
	for _, key := range []string{"audit/log", "requests/B_Weird Key!", "rollouts/" + strings.Repeat("x", 300)} {
		n := objectName(key)
		if len(n) > 253 || strings.ContainsAny(n, "_/ !") || n != strings.ToLower(n) {
			t.Errorf("objectName(%q) = %q is not a valid name", key, n)
		}
	}
	if objectName("a/b") == objectName("a/B") {
		t.Error("distinct keys must not share a ConfigMap")
	}
}
