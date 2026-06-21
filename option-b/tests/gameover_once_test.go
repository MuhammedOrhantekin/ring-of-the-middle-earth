package tests

import (
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// GameOver must be reported only via out.GameOver (the engine publishes it
// exactly once through a transactional producer, spec §13/K6). It must NOT
// also appear in out.Events, or PublishTurnEvents would emit a second,
// non-transactional copy and break exactly-once.
func TestGameOverNotDuplicatedInEvents(t *testing.T) {
	game.InitPathRegistry(map[string]config.PathConfig{})
	graph := game.NewGraph(map[string]config.PathConfig{})

	cache := game.WorldStateCache{
		Turn: 5, // > hidden-until-turn (3) so detection is active
		Units: map[string]game.UnitSnapshot{
			"ring-bearer": {UnitID: "ring-bearer", Config: config.UnitConfig{Class: "RingBearer", Side: "FREE_PEOPLES"}, CurrentRegion: "weathertop", Status: game.UnitActive},
			"witch-king":  {UnitID: "witch-king", Config: config.UnitConfig{Class: "Nazgul", Side: "SHADOW", DetectionRange: 1}, CurrentRegion: "weathertop", Status: game.UnitActive},
		},
		Paths:     map[string]game.PathState{},
		Regions:   map[string]game.RegionState{"weathertop": {RegionID: "weathertop"}},
		LightView: game.LightSideView{RingBearerRegion: "weathertop"},
	}

	out := game.ProcessTurn(game.TurnInput{Turn: 5}, cache, graph, 3, 40)

	if out.GameOver == nil {
		t.Fatal("expected a GameOver (Nazgul co-located with exposed Ring Bearer)")
	}
	for _, ev := range out.Events {
		if ev.Topic == "game.broadcast" {
			if _, isGameOver := ev.Payload["winner"]; isGameOver {
				t.Fatalf("GameOver leaked into out.Events (would be published twice): %v", ev.Payload)
			}
		}
	}
}
