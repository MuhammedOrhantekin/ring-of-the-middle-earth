package tests

import (
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// Spec §5 / Player Guide §7.1: a FellowshipGuard stationed at a path endpoint
// prevents a Nazgul from permanently blocking that path. Without a guard the
// same BlockPath order must succeed. Demo Scenario 2 relies on this.
func TestFellowshipGuardBlocksNazgulBlock(t *testing.T) {
	const pathID = "bree-to-rivendell"
	paths := map[string]config.PathConfig{
		pathID: {PathID: pathID, From: "bree", To: "rivendell", Cost: 2},
	}
	game.InitPathRegistry(paths)
	graph := game.NewGraph(paths)

	// Helper builds a fresh world each sub-test so the Nazgul's BlockPath order
	// is the only thing under test.
	newWorld := func(withGuard bool) game.WorldStateCache {
		units := map[string]game.UnitSnapshot{
			"nazgul-1": {
				UnitID:        "nazgul-1",
				Config:        config.UnitConfig{ID: "nazgul-1", Class: "Nazgul", Side: "SHADOW"},
				CurrentRegion: "bree",
				Status:        game.UnitActive,
			},
		}
		if withGuard {
			units["guard-1"] = game.UnitSnapshot{
				UnitID:        "guard-1",
				Config:        config.UnitConfig{ID: "guard-1", Class: "FellowshipGuard", Side: "FREE_PEOPLES"},
				CurrentRegion: "rivendell", // the *other* endpoint of the path
				Status:        game.UnitActive,
			}
		}
		return game.WorldStateCache{
			Turn:   1,
			Units:  units,
			Paths:  map[string]game.PathState{pathID: {PathID: pathID, Status: game.PathOpen}},
			Regions: map[string]game.RegionState{
				"bree":      {RegionID: "bree"},
				"rivendell": {RegionID: "rivendell"},
			},
		}
	}

	blockOrder := game.Order{OrderType: game.OrderBlockPath, UnitID: "nazgul-1", Turn: 2, PathID: pathID}

	t.Run("guard present → block fails", func(t *testing.T) {
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: []game.Order{blockOrder}}, newWorld(true), graph, 3, 40)
		if got := out.Cache.Paths[pathID].Status; got == game.PathBlocked {
			t.Fatalf("path became %s; expected the guard to deny the block", got)
		}
	})

	t.Run("no guard → block succeeds", func(t *testing.T) {
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: []game.Order{blockOrder}}, newWorld(false), graph, 3, 40)
		if got := out.Cache.Paths[pathID].Status; got != game.PathBlocked {
			t.Fatalf("path is %s; expected BLOCKED with no guard present", got)
		}
		if by := out.Cache.Paths[pathID].BlockedBy; by != "nazgul-1" {
			t.Fatalf("blockedBy = %q; want nazgul-1", by)
		}
	})

	// A guard that arrives *after* the block was established reverts it: a guard
	// at an endpoint denies the Nazgul a permanent block (spec §5 / §7.1).
	t.Run("guard arrives at existing block → reverts to OPEN", func(t *testing.T) {
		w := newWorld(true)
		// Pre-set the path as already BLOCKED by the Nazgul, no new order issued.
		w.Paths[pathID] = game.PathState{PathID: pathID, Status: game.PathBlocked, BlockedBy: "nazgul-1"}
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: nil}, w, graph, 3, 40)
		if got := out.Cache.Paths[pathID].Status; got != game.PathOpen {
			t.Fatalf("path is %s; expected the arriving guard to reopen it", got)
		}
		if by := out.Cache.Paths[pathID].BlockedBy; by != "" {
			t.Fatalf("blockedBy = %q; want cleared", by)
		}
	})
}
