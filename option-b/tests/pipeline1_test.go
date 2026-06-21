package tests

import (
	"context"
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/pipeline"
)

// Spec §35 / B8 — Pipeline 1 (Route Risk):
//
// 1. Route with known threat and surveillance values → correct riskScore
// 2. Nazgul within 2 hops → proximity count adds correctly to score

func threeRegionMap() (game.WorldStateCache, *game.Graph, map[string]config.PathConfig) {
	// Minimal A-B-C graph gives deterministic threat, surveillance, and
	// proximity totals without loading the full Middle Earth config.
	paths := map[string]config.PathConfig{
		"a-b": {PathID: "a-b", From: "A", To: "B", Cost: 1},
		"b-c": {PathID: "b-c", From: "B", To: "C", Cost: 2},
	}
	graph := game.NewGraph(paths)
	cache := game.WorldStateCache{
		Units: map[string]game.UnitSnapshot{},
		Regions: map[string]game.RegionState{
			"A": {RegionID: "A", ThreatLevel: 0},
			"B": {RegionID: "B", ThreatLevel: 3},
			"C": {RegionID: "C", ThreatLevel: 5},
		},
		Paths: map[string]game.PathState{
			"a-b": {PathID: "a-b", Status: game.PathOpen, SurveillanceLevel: 2},
			"b-c": {PathID: "b-c", Status: game.PathThreatened, SurveillanceLevel: 1},
		},
		UnitConfigs: map[string]config.UnitConfig{},
	}
	return cache, graph, paths
}

func TestPipeline1_RiskScoreKnownInputs(t *testing.T) {
	cache, graph, paths := threeRegionMap()
	cand := pipeline.RouteCandidate{Name: "main", Paths: []string{"a-b", "b-c"}}

	// Expected:
	//   threatLevel destinations: B=3, C=5     → 8
	//   surveillance sum: 2+1=3 *3             → 9
	//   THREATENED count: 1 * 2                → 2
	//   BLOCKED count:    0 * 5                → 0
	//   nazgulProx:       0 * 2                → 0
	//   total                                  = 19
	got := pipeline.ComputeRouteRisk(
		context.Background(),
		cache, graph, paths,
		[]pipeline.RouteCandidate{cand},
		pipeline.RouteRiskOptions{},
	)
	if len(got.Routes) != 1 {
		t.Fatalf("expected 1 route; got %d", len(got.Routes))
	}
	if got.Routes[0].Risk != 19 {
		t.Errorf("risk = %d, want 19", got.Routes[0].Risk)
	}
}

func TestPipeline1_NazgulProximityAdds(t *testing.T) {
	cache, graph, paths := threeRegionMap()

	// Place a Nazgul one hop from region B (the route touches B).
	cache.Units["nazgul1"] = game.UnitSnapshot{
		UnitID:        "nazgul1",
		Config:        config.UnitConfig{ID: "nazgul1", Class: "Nazgul", Side: "SHADOW"},
		CurrentRegion: "A", // directly in the route
		Status:        game.UnitActive,
	}

	cand := pipeline.RouteCandidate{Name: "main", Paths: []string{"a-b", "b-c"}}
	got := pipeline.ComputeRouteRisk(
		context.Background(),
		cache, graph, paths,
		[]pipeline.RouteCandidate{cand},
		pipeline.RouteRiskOptions{},
	)
	if len(got.Routes) != 1 {
		t.Fatalf("expected 1 route; got %d", len(got.Routes))
	}
	// Same base score (19) + 1 nazgul × 2 = 21
	if got.Routes[0].Risk != 21 {
		t.Errorf("risk with Nazgul proximity = %d, want 21", got.Routes[0].Risk)
	}
}
