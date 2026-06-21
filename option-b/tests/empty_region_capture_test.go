package tests

import (
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// An undefended enemy region must still be capturable: with no defenders the
// defender power is just terrain + fortification (spec §4.1). A lone Nazgul (3)
// beats an empty FORTRESS (terrain 2) → the city flips control.
func TestAttackEmptyEnemyRegionCaptures(t *testing.T) {
	game.InitPathRegistry(map[string]config.PathConfig{})
	graph := game.NewGraph(map[string]config.PathConfig{})

	cache := game.WorldStateCache{
		Turn: 1,
		Units: map[string]game.UnitSnapshot{
			"nazgul-2": {
				UnitID:          "nazgul-2",
				Config:          config.UnitConfig{ID: "nazgul-2", Class: "Nazgul", Side: "SHADOW"},
				CurrentRegion:   "osgiliath",
				CurrentStrength: 3,
				Status:          game.UnitActive,
			},
		},
		Paths: map[string]game.PathState{},
		Regions: map[string]game.RegionState{
			"osgiliath":    {RegionID: "osgiliath", Control: "NEUTRAL"},
			"minas-tirith": {RegionID: "minas-tirith", Control: "FREE_PEOPLES", Terrain: "FORTRESS"}, // empty
		},
	}
	in := game.TurnInput{Turn: 2, Orders: []game.Order{{
		OrderType: game.OrderAttackRegion, UnitID: "nazgul-2", Turn: 2, TargetRegion: "minas-tirith",
	}}}

	out := game.ProcessTurn(in, cache, graph, 3, 40)
	if got := out.Cache.Regions["minas-tirith"].Control; got != "SHADOW" {
		t.Fatalf("minas-tirith control = %q; want SHADOW (empty fortress 3 > 2 captured)", got)
	}
}
