package tests

import (
	"context"
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/pipeline"
)

// Spec §35 / B8 — Pipeline 2 (Interception):
//
// 1. Positive intercept window → score > 0
// 2. Negative intercept window → score = 0.0

func TestPipeline2_PositiveIntercept(t *testing.T) {
	// Route: A → B → C with traversal costs 5+5=10.
	// Nazgul starts at A; turnsToIntercept to B is 1 (one hop, cost 1).
	// rbTurnsToReach(B) = 5; window = 5 - 1 = 4 (positive).
	// score = 1.0 - 1/2 = 0.5
	paths := map[string]config.PathConfig{
		"a-b": {PathID: "a-b", From: "A", To: "B", Cost: 5},
		"b-c": {PathID: "b-c", From: "B", To: "C", Cost: 5},
	}
	graph := game.NewGraph(paths)
	// Need a direct adjacency from Nazgul-start to target B for tti=1.
	// Add a fast back-channel A-B-fast with cost 1.
	paths["a-b-fast"] = config.PathConfig{PathID: "a-b-fast", From: "A", To: "B", Cost: 1}
	graph = game.NewGraph(paths)

	cache := game.WorldStateCache{
		Units: map[string]game.UnitSnapshot{
			"naz": {
				UnitID:        "naz",
				Config:        config.UnitConfig{ID: "naz", Class: "Nazgul", Side: "SHADOW"},
				CurrentRegion: "A",
				Status:        game.UnitActive,
			},
		},
		UnitConfigs: map[string]config.UnitConfig{},
		Regions:     map[string]game.RegionState{},
		Paths:       map[string]game.PathState{},
	}

	cand := pipeline.RouteCandidate{Name: "main", Paths: []string{"a-b", "b-c"}}
	plan := pipeline.ComputeIntercept(
		context.Background(),
		cache, graph, paths,
		[]pipeline.RouteCandidate{cand},
		pipeline.InterceptOptions{},
	)
	if len(plan.ByUnit) != 1 {
		t.Fatalf("expected 1 entry; got %d", len(plan.ByUnit))
	}
	e := plan.ByUnit[0]
	if e.UnitID != "naz" {
		t.Errorf("expected naz; got %s", e.UnitID)
	}
	if e.Score <= 0 {
		t.Errorf("positive intercept window should produce score > 0; got %v", e.Score)
	}
}

func TestPipeline2_NegativeWindowScoreZero(t *testing.T) {
	// Route: A → B traversal cost 1.
	// Nazgul starts at a region that needs 5 hops to reach B.
	// turnsToIntercept = 5; rbTurnsToReach(B) = 1; window = -4.
	// score must be 0.0.
	paths := map[string]config.PathConfig{
		"a-b":  {PathID: "a-b", From: "A", To: "B", Cost: 1},
		"x-y":  {PathID: "x-y", From: "X", To: "Y", Cost: 1},
		"y-z":  {PathID: "y-z", From: "Y", To: "Z", Cost: 1},
		"z-w":  {PathID: "z-w", From: "Z", To: "W", Cost: 1},
		"w-v":  {PathID: "w-v", From: "W", To: "V", Cost: 1},
		"v-b":  {PathID: "v-b", From: "V", To: "B", Cost: 1},
	}
	graph := game.NewGraph(paths)

	cache := game.WorldStateCache{
		Units: map[string]game.UnitSnapshot{
			"naz": {
				UnitID:        "naz",
				Config:        config.UnitConfig{ID: "naz", Class: "Nazgul", Side: "SHADOW"},
				CurrentRegion: "X", // 5 hops to B
				Status:        game.UnitActive,
			},
		},
		UnitConfigs: map[string]config.UnitConfig{},
		Regions:     map[string]game.RegionState{},
		Paths:       map[string]game.PathState{},
	}

	cand := pipeline.RouteCandidate{Name: "fast", Paths: []string{"a-b"}}
	plan := pipeline.ComputeIntercept(
		context.Background(),
		cache, graph, paths,
		[]pipeline.RouteCandidate{cand},
		pipeline.InterceptOptions{},
	)
	if len(plan.ByUnit) != 1 {
		t.Fatalf("expected 1 entry; got %d", len(plan.ByUnit))
	}
	if plan.ByUnit[0].Score != 0.0 {
		t.Errorf("negative window must produce score=0; got %v", plan.ByUnit[0].Score)
	}
}
