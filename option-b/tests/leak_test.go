package tests

import (
	"context"
	"runtime"
	"testing"
	"time"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
	"ring-of-the-middle-earth/internal/pipeline"
)

// Spec §31 / B9: "Verify zero goroutine leaks with pprof after 10 turns."
//
// These tests spin up the Router and both Pipelines, simulate 10 turns
// worth of events, shut everything down, and assert that goroutine count
// returns to near-baseline. A leak means some goroutine was spawned but
// never reaped — the test catches that without requiring a running HTTP
// pprof server.

// stabilise waits briefly for background goroutines to settle and returns
// the current count.
func stabilise() int {
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	return runtime.NumGoroutine()
}

func TestLeak_RouterNoLeakAfter10Turns(t *testing.T) {
	baseline := stabilise()

	r, in, light, dark, cacheUpd, engine, _ := newTestRouter()

	// Simulate 10 turns: each turn produces a broadcast snapshot, a
	// ring.position update, a ring.detection event, and unit/region/path
	// events — the full set the Router handles.
	for turn := 1; turn <= 10; turn++ {
		in <- kafka.RawEvent{
			Topic: kafka.TopicBroadcast,
			Key:   "snap",
			Value: map[string]any{
				"turn": turn,
				"units": []any{
					map[string]any{"unitId": "frodo", "currentRegion": "rivendell"},
				},
			},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicRingPosition,
			Key:   "FREE_PEOPLES",
			Value: map[string]any{"trueRegion": "weathertop"},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicRingDetection,
			Key:   "SHADOW",
			Value: map[string]any{"regionId": "weathertop", "turn": turn},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicEventsUnit,
			Key:   "aragorn",
			Value: map[string]any{"unitId": "aragorn", "currentRegion": "bree"},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicEventsRegion,
			Key:   "bree",
			Value: map[string]any{"regionId": "bree", "control": "FREE_PEOPLES"},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicEventsPath,
			Key:   "shire-to-bree",
			Value: map[string]any{"pathId": "shire-to-bree", "status": "OPEN"},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicOrdersValidated,
			Key:   "aragorn",
			Value: map[string]any{"unitId": "aragorn", "orderType": "ASSIGN_ROUTE"},
		}
		in <- kafka.RawEvent{
			Topic: kafka.TopicSession,
			Key:   "current",
			Value: map[string]any{"currentTurn": turn},
		}

		// Drain output channels so the router doesn't block.
		drain(light)
		drain(dark)
		drain(cacheUpd)
		drain(engine)
	}

	r.Stop()

	after := stabilise()
	leaked := after - baseline
	// Allow a small margin (runtime timers, GC finalizers, etc.).
	if leaked > 2 {
		t.Errorf("goroutine leak after 10 turns: baseline=%d after=%d leaked=%d",
			baseline, after, leaked)
	}
}

func TestLeak_Pipeline1NoLeak(t *testing.T) {
	baseline := stabilise()

	paths := map[string]config.PathConfig{
		"a-b": {PathID: "a-b", From: "A", To: "B", Cost: 1},
		"b-c": {PathID: "b-c", From: "B", To: "C", Cost: 1},
	}
	graph := game.NewGraph(paths)
	cache := game.WorldStateCache{
		Units:       map[string]game.UnitSnapshot{},
		Regions:     map[string]game.RegionState{"A": {}, "B": {}, "C": {}},
		Paths:       map[string]game.PathState{"a-b": {}, "b-c": {}},
		UnitConfigs: map[string]config.UnitConfig{},
	}
	cand := pipeline.RouteCandidate{Name: "test", Paths: []string{"a-b", "b-c"}}

	for i := 0; i < 10; i++ {
		pipeline.ComputeRouteRisk(
			context.Background(),
			cache, graph, paths,
			[]pipeline.RouteCandidate{cand},
			pipeline.RouteRiskOptions{},
		)
	}

	after := stabilise()
	leaked := after - baseline
	if leaked > 2 {
		t.Errorf("Pipeline 1 goroutine leak: baseline=%d after=%d leaked=%d",
			baseline, after, leaked)
	}
}

func TestLeak_Pipeline2NoLeak(t *testing.T) {
	baseline := stabilise()

	paths := map[string]config.PathConfig{
		"a-b": {PathID: "a-b", From: "A", To: "B", Cost: 1},
	}
	graph := game.NewGraph(paths)
	cache := game.WorldStateCache{
		Units: map[string]game.UnitSnapshot{
			"naz": {
				UnitID:        "naz",
				Config:        config.UnitConfig{ID: "naz", Class: "Nazgul", Side: "SHADOW"},
				CurrentRegion: "A",
				Status:        game.UnitActive,
			},
		},
		Regions:     map[string]game.RegionState{},
		Paths:       map[string]game.PathState{},
		UnitConfigs: map[string]config.UnitConfig{},
	}
	cand := pipeline.RouteCandidate{Name: "test", Paths: []string{"a-b"}}

	for i := 0; i < 10; i++ {
		pipeline.ComputeIntercept(
			context.Background(),
			cache, graph, paths,
			[]pipeline.RouteCandidate{cand},
			pipeline.InterceptOptions{},
		)
	}

	after := stabilise()
	leaked := after - baseline
	if leaked > 2 {
		t.Errorf("Pipeline 2 goroutine leak: baseline=%d after=%d leaked=%d",
			baseline, after, leaked)
	}
}

// drain reads all immediately available events from a channel.
func drain(ch <-chan kafka.RawEvent) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}
