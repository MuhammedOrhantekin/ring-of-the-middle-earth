package tests

import (
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// ReinforceRegion is standard movement: it may only reach a directly adjacent
// region (spec §5). DeployNazgul stays long-range and is covered elsewhere.
func TestReinforceRegionAdjacentOnly(t *testing.T) {
	paths := map[string]config.PathConfig{
		"rivendell-bree": {PathID: "rivendell-bree", From: "rivendell", To: "bree", Cost: 1},
		"bree-moria":     {PathID: "bree-moria", From: "bree", To: "moria", Cost: 1},
	}
	game.InitPathRegistry(paths)
	graph := game.NewGraph(paths)

	world := func() game.WorldStateCache {
		return game.WorldStateCache{
			Turn: 1,
			Units: map[string]game.UnitSnapshot{
				"gandalf": {
					UnitID:        "gandalf",
					Config:        config.UnitConfig{ID: "gandalf", Class: "Maia", Side: "FREE_PEOPLES"},
					CurrentRegion: "rivendell",
					Status:        game.UnitActive,
				},
			},
			Paths: map[string]game.PathState{},
			Regions: map[string]game.RegionState{
				"rivendell": {RegionID: "rivendell"}, "bree": {RegionID: "bree"}, "moria": {RegionID: "moria"},
			},
		}
	}

	order := func(target string) game.Order {
		return game.Order{OrderType: game.OrderReinforceRegion, UnitID: "gandalf", Turn: 2, TargetRegion: target}
	}

	t.Run("adjacent → moves", func(t *testing.T) {
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: []game.Order{order("bree")}}, world(), graph, 3, 40)
		if got := out.Cache.Units["gandalf"].CurrentRegion; got != "bree" {
			t.Fatalf("gandalf at %q; want bree (adjacent move should succeed)", got)
		}
	})

	t.Run("non-adjacent → stays", func(t *testing.T) {
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: []game.Order{order("moria")}}, world(), graph, 3, 40)
		if got := out.Cache.Units["gandalf"].CurrentRegion; got != "rivendell" {
			t.Fatalf("gandalf at %q; want rivendell (2-hop move must be rejected)", got)
		}
	})
}
