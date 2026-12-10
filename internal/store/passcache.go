package store

import (
	"context"
	"sync"
)

// A pass cache memoizes reads for one pass of work that judges many objects
// at once, such as one run of the release controller. Each held source asks
// for the same Kustomizations and HelmReleases; listing them once per pass
// instead of once per source keeps a pass linear in the size of the fleet.
//
// What a pass cache returns is shared: callers must not modify it.
type passCache struct {
	mu sync.Mutex
	m  map[any]*passEntry
}

type passEntry struct {
	once sync.Once
	val  any
	err  error
}

type passCacheKey struct{}

// WithPassCache returns a context whose reads through Memo are made once.
// A context that already has one keeps it.
func WithPassCache(ctx context.Context) context.Context {
	if _, ok := ctx.Value(passCacheKey{}).(*passCache); ok {
		return ctx
	}
	return context.WithValue(ctx, passCacheKey{}, &passCache{m: map[any]*passEntry{}})
}

// Memo returns fn's result for key, computed once per pass cache. Without a
// pass cache on ctx it calls fn every time. Keys must be comparable and
// should be of a type private to the caller's package.
func Memo[T any](ctx context.Context, key any, fn func() (T, error)) (T, error) {
	pc, ok := ctx.Value(passCacheKey{}).(*passCache)
	if !ok {
		return fn()
	}
	pc.mu.Lock()
	e := pc.m[key]
	if e == nil {
		e = &passEntry{}
		pc.m[key] = e
	}
	pc.mu.Unlock()
	e.once.Do(func() { e.val, e.err = fn() })
	v, _ := e.val.(T)
	return v, e.err
}
