package worker

import (
	"slices"
	"sync"
)

// Registry tracks active local and remote workers and notifies watchers when
// named workers become ready.
type Registry struct {
	mu       sync.Mutex
	ready    map[string]bool
	watchers map[string][]func()
}

// NewRegistry creates an empty worker Registry.
func NewRegistry() *Registry {
	return &Registry{
		ready:    make(map[string]bool),
		watchers: make(map[string][]func()),
	}
}

// MarkReady records worker name as ready and notifies any registered watchers.
func (r *Registry) MarkReady(name string) {
	r.mu.Lock()
	r.ready[name] = true
	cbs := r.watchers[name]
	delete(r.watchers, name)
	r.mu.Unlock()

	for _, cb := range cbs {
		cb()
	}
}

// MarkStopped removes name from the ready set.
func (r *Registry) MarkStopped(name string) {
	r.mu.Lock()
	delete(r.ready, name)
	r.mu.Unlock()
}

// IsReady reports whether name is currently marked ready.
func (r *Registry) IsReady(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ready[name]
}

// List returns the sorted names of all ready workers.
func (r *Registry) List() []string {
	r.mu.Lock()
	names := make([]string, 0, len(r.ready))
	for k := range r.ready {
		names = append(names, k)
	}
	r.mu.Unlock()
	slices.Sort(names)
	return names
}

// Watch invokes fn immediately if name is already ready, or once it becomes ready.
func (r *Registry) Watch(name string, fn func()) {
	r.mu.Lock()
	if r.ready[name] {
		r.mu.Unlock()
		fn()
		return
	}
	r.watchers[name] = append(r.watchers[name], fn)
	r.mu.Unlock()
}
