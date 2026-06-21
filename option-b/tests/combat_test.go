package tests

import (
	"testing"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// Spec §35 / B3 — 6 combat cases verifying every modifier:
//
// 1. Attacker(5) vs Defender(5, PLAINS)           → tie (defender wins on tie per spec §4)
// 2. Attacker(5) vs Defender(5, FORTRESS)         → defender wins
// 3. UrukHai(5, ignoresFortress) vs (5, FORTRESS) → tie
// 4. UrukHai(5) vs (5, FORTRESS, fortified)       → defender wins
// 5. Leadership bonus stacks on co-located allies
// 6. Indestructible unit's strength floors at 1

func attacker(strength int, mods ...func(*config.UnitConfig)) game.UnitSnapshot {
	// Small builder keeps each combat case focused on the rule being tested.
	c := config.UnitConfig{ID: "atk", Class: "Hero", Side: "FREE_PEOPLES", Strength: strength}
	for _, m := range mods {
		m(&c)
	}
	return game.UnitSnapshot{
		UnitID:          c.ID,
		Config:          c,
		CurrentStrength: strength,
		Status:          game.UnitActive,
	}
}

func defender(strength int) game.UnitSnapshot {
	// Default defender has no modifiers; tests opt into terrain/fortification
	// through region() instead.
	c := config.UnitConfig{ID: "def", Class: "Hero", Side: "SHADOW", Strength: strength}
	return game.UnitSnapshot{
		UnitID:          c.ID,
		Config:          c,
		CurrentStrength: strength,
		Status:          game.UnitActive,
	}
}

func region(terrain string, fortified bool) game.RegionState {
	// Only fields used by ResolveCombat are populated in these unit tests.
	return game.RegionState{RegionID: "r", Control: "SHADOW", Terrain: terrain, Fortified: fortified}
}

func TestCombat_TiePlains(t *testing.T) {
	atk := []game.UnitSnapshot{attacker(5)}
	def := []game.UnitSnapshot{defender(5)}
	res, _, _ := game.ResolveCombat(atk, def, region("PLAINS", false))
	if res.AttackerWon {
		t.Fatalf("PLAINS 5v5 should be a tie (defender wins), got attacker win; powers atk=%d def=%d",
			res.AttackerPower, res.DefenderPower)
	}
}

func TestCombat_FortressDefenderWins(t *testing.T) {
	atk := []game.UnitSnapshot{attacker(5)}
	def := []game.UnitSnapshot{defender(5)}
	res, _, _ := game.ResolveCombat(atk, def, region("FORTRESS", false))
	if res.AttackerWon {
		t.Fatalf("FORTRESS terrain bonus +2 → defender 7 vs attacker 5; got attacker win")
	}
	if res.DefenderPower-res.AttackerPower != 2 {
		t.Errorf("expected defender power 2 higher than attacker; got atk=%d def=%d",
			res.AttackerPower, res.DefenderPower)
	}
}

func TestCombat_UrukHaiIgnoresFortress(t *testing.T) {
	atk := []game.UnitSnapshot{attacker(5, func(c *config.UnitConfig) {
		c.Class = "UrukHai"
		c.IgnoresFortress = true
	})}
	def := []game.UnitSnapshot{defender(5)}
	res, _, _ := game.ResolveCombat(atk, def, region("FORTRESS", false))
	if res.AttackerWon {
		t.Fatalf("ignoresFortress strips terrain bonus → tie expected, got attacker win")
	}
	// Tie semantics in this impl: attackerPower == defenderPower → defender wins.
	if res.AttackerPower != res.DefenderPower {
		t.Errorf("expected equal powers (tie); got atk=%d def=%d",
			res.AttackerPower, res.DefenderPower)
	}
}

func TestCombat_FortifiedDefenderStillWins(t *testing.T) {
	atk := []game.UnitSnapshot{attacker(5, func(c *config.UnitConfig) {
		c.Class = "UrukHai"
		c.IgnoresFortress = true
	})}
	def := []game.UnitSnapshot{defender(5)}
	// fortified=true contributes +2 fortification bonus even when terrain is ignored.
	res, _, _ := game.ResolveCombat(atk, def, region("FORTRESS", true))
	if res.AttackerWon {
		t.Fatalf("fortified region +2 → defender wins; got attacker win")
	}
	if res.DefenderPower-res.AttackerPower != 2 {
		t.Errorf("expected fortification +2 only; got atk=%d def=%d",
			res.AttackerPower, res.DefenderPower)
	}
}

func TestCombat_LeadershipBonusApplied(t *testing.T) {
	leader := game.UnitSnapshot{
		UnitID: "leader",
		Config: config.UnitConfig{ID: "leader", Class: "Hero", Side: "FREE_PEOPLES",
			Leadership: true, LeadershipBonus: 2, Strength: 4},
		CurrentStrength: 4,
		Status:          game.UnitActive,
	}
	ally := game.UnitSnapshot{
		UnitID:          "ally",
		Config:          config.UnitConfig{ID: "ally", Class: "Hero", Side: "FREE_PEOPLES", Strength: 3},
		CurrentStrength: 3,
		Status:          game.UnitActive,
	}
	atk := []game.UnitSnapshot{leader, ally}
	def := []game.UnitSnapshot{defender(10)}
	res, _, _ := game.ResolveCombat(atk, def, region("PLAINS", false))

	// leader contributes 4 + bonus from any *other* leader (none) = 4
	// ally contributes 3 + leader's +2 bonus = 5
	// total attacker power = 9
	if res.AttackerPower != 9 {
		t.Errorf("expected attacker power 9 (leader 4 + ally 3+2); got %d", res.AttackerPower)
	}
}

func TestCombat_IndestructibleFloorsAtOne(t *testing.T) {
	indestructible := game.UnitSnapshot{
		UnitID: "indes",
		Config: config.UnitConfig{ID: "indes", Side: "SHADOW", Class: "Maia",
			Indestructible: true, Strength: 2},
		CurrentStrength: 2,
		Status:          game.UnitActive,
	}
	atk := []game.UnitSnapshot{attacker(10)}
	def := []game.UnitSnapshot{indestructible}
	res, _, newDef := game.ResolveCombat(atk, def, region("PLAINS", false))
	if !res.AttackerWon {
		t.Fatalf("attacker 10 vs indestructible 2 should win; got loss")
	}
	if newDef[0].CurrentStrength != 1 {
		t.Errorf("indestructible should floor at 1 strength; got %d", newDef[0].CurrentStrength)
	}
	if newDef[0].Status == game.UnitDestroyed {
		t.Errorf("indestructible should never be DESTROYED; got status=%s", newDef[0].Status)
	}
}
