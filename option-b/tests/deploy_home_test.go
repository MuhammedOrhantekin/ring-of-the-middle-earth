package tests

import (
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// DeployNazgul is the long-range jump from home only. At the start region it
// places the Nazgul anywhere; off-home the order is ignored (the Nazgul must
// route instead), which is what stops it teleporting onto a detected RB.
func TestDeployNazgulOnlyFromHome(t *testing.T) {
	game.InitPathRegistry(map[string]config.PathConfig{})
	graph := game.NewGraph(map[string]config.PathConfig{})

	nazgulAt := func(region string) game.WorldStateCache {
		return game.WorldStateCache{
			Turn: 1,
			Units: map[string]game.UnitSnapshot{
				"witch-king": {
					UnitID:        "witch-king",
					Config:        config.UnitConfig{ID: "witch-king", Class: "Nazgul", Side: "SHADOW", StartRegion: "minas-morgul"},
					CurrentRegion: region,
					Status:        game.UnitActive,
				},
			},
			Paths:   map[string]game.PathState{},
			Regions: map[string]game.RegionState{"minas-morgul": {RegionID: "minas-morgul"}, "bree": {RegionID: "bree"}},
		}
	}
	deploy := game.Order{OrderType: game.OrderDeployNazgul, UnitID: "witch-king", Turn: 2, TargetRegion: "bree"}

	t.Run("from home → deploys anywhere", func(t *testing.T) {
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: []game.Order{deploy}}, nazgulAt("minas-morgul"), graph, 3, 40)
		if got := out.Cache.Units["witch-king"].CurrentRegion; got != "bree" {
			t.Fatalf("nazgul at %q; want bree (home deploy should succeed)", got)
		}
	})

	t.Run("off home → deploy ignored", func(t *testing.T) {
		out := game.ProcessTurn(game.TurnInput{Turn: 2, Orders: []game.Order{deploy}}, nazgulAt("weathertop"), graph, 3, 40)
		if got := out.Cache.Units["witch-king"].CurrentRegion; got != "weathertop" {
			t.Fatalf("nazgul at %q; want weathertop (off-home deploy must be ignored)", got)
		}
	})
}
