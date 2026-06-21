package cache

import (
	"sync"

	"ring-of-the-middle-earth/internal/game"
)

// Manager owns the single mutable WorldStateCache for this engine
// instance (spec §28 "CacheManager goroutine, owns WorldStateCache,
// sends value copies to workers — never pointers").
//
// All reads go through Snapshot() which returns a deep-copy. All writes
// go through Apply() and are serialised by the owning goroutine.
type Manager struct {
	cache game.WorldStateCache

	updates chan game.WorldStateCache        // full-cache replacement after a turn
	patches chan func(*game.WorldStateCache) // fine-grained mutation (cacheUpdater)
	reads   chan chan game.WorldStateCache

	wg   sync.WaitGroup
	done chan struct{}
}

// NewManager seeds the cache with the given initial state.
func NewManager(initial game.WorldStateCache) *Manager {
	return &Manager{
		cache:   initial,
		updates: make(chan game.WorldStateCache, 8),
		patches: make(chan func(*game.WorldStateCache), 256),
		reads:   make(chan chan game.WorldStateCache, 32),
		done:    make(chan struct{}),
	}
}

// Run starts the owning goroutine. Returns immediately.
func (m *Manager) Run() {
	m.wg.Add(1)
	go m.loop()
}

func (m *Manager) loop() {
	defer m.wg.Done()
	for {
		select {
		case <-m.done:
			return
		case nc := <-m.updates:
			// Full replacement is used after /game/start and after the leader
			// engine finishes a turn.
			m.cache = nc
		case patch := <-m.patches:
			// Patches mutate the live cache atomically (under the manager
			// goroutine). Used by cacheUpdater so it doesn't race with
			// full-cache Apply calls from the handler.
			patch(&m.cache)
		case resp := <-m.reads:
			// Send a deep copy — never share pointers to the live cache.
			resp <- deepCopy(m.cache)
		}
	}
}

// Snapshot returns a deep copy of the current cache. Safe to call from
// any goroutine. Used by HTTP handlers and the pipeline workers.
func (m *Manager) Snapshot() game.WorldStateCache {
	resp := make(chan game.WorldStateCache, 1)
	m.reads <- resp
	return <-resp
}

// Apply replaces the cache with a new value (typically the output of
// game.ProcessTurn). The manager applies it on its own goroutine.
func (m *Manager) Apply(nc game.WorldStateCache) {
	m.updates <- nc
}

// Patch runs fn against the live cache on the manager goroutine. Used
// for fine-grained updates (single unit / path / region) from the event
// consumer — never races with a full-cache Apply.
func (m *Manager) Patch(fn func(*game.WorldStateCache)) {
	m.patches <- fn
}

// Stop signals the manager to exit and waits for the goroutine.
func (m *Manager) Stop() {
	close(m.done)
	m.wg.Wait()
}

// deepCopy clones every map inside the cache so the caller cannot
// accidentally mutate the manager's state.
func deepCopy(c game.WorldStateCache) game.WorldStateCache {
	out := game.WorldStateCache{
		Turn:          c.Turn,
		TurnStartedAt: c.TurnStartedAt,
		Units:         make(map[string]game.UnitSnapshot, len(c.Units)),
		Regions:       make(map[string]game.RegionState, len(c.Regions)),
		Paths:         make(map[string]game.PathState, len(c.Paths)),
		UnitConfigs:   c.UnitConfigs, // read-only — safe to share
		LightView:     c.LightView,
		DarkView:      c.DarkView,
		Winner:        c.Winner,
		WinCause:      c.WinCause,
	}
	for k, v := range c.Units {
		// route slice is the only sub-mutable field
		if v.Route != nil {
			r := make([]string, len(v.Route))
			copy(r, v.Route)
			v.Route = r
		}
		out.Units[k] = v
	}
	for k, v := range c.Regions {
		out.Regions[k] = v
	}
	for k, v := range c.Paths {
		out.Paths[k] = v
	}
	// LightView.AssignedRoute is a slice — deep copy.
	if c.LightView.AssignedRoute != nil {
		r := make([]string, len(c.LightView.AssignedRoute))
		copy(r, c.LightView.AssignedRoute)
		out.LightView.AssignedRoute = r
	}
	return out
}
