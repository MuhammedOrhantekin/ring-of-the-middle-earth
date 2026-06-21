package api

import (
	"slices"
	"testing"

	"ring-of-the-middle-earth/internal/config"
)

// GondorArmy's class falls through to the default switch arm, so FortifyRegion
// must be gated on config.canFortify (not nested in a class case) or it can
// never fortify Minas Tirith (spec "FortifyRegion — GondorArmy only").
func TestGondorArmyCanFortify(t *testing.T) {
	gondor := config.UnitConfig{Class: "GondorArmy", Side: "FREE_PEOPLES", CanFortify: true}
	got := availableForConfig(gondor, false)
	if !slices.Contains(got, "FORTIFY_REGION") {
		t.Fatalf("GondorArmy orders %v missing FORTIFY_REGION", got)
	}
	// A non-fortifying unit must NOT get it.
	guard := config.UnitConfig{Class: "FellowshipGuard", Side: "FREE_PEOPLES"}
	if slices.Contains(availableForConfig(guard, false), "FORTIFY_REGION") {
		t.Fatalf("FellowshipGuard should not have FORTIFY_REGION")
	}
}

// Nazgul deploy long-range only from home (game start / post-respawn); once on
// the map they move via routes, so DeployNazgul disappears and ASSIGN_ROUTE is
// always present.
func TestNazgulDeployGatedToHome(t *testing.T) {
	nazgul := config.UnitConfig{Class: "Nazgul", Side: "SHADOW", StartRegion: "minas-morgul"}

	atHome := availableForConfig(nazgul, true)
	if !slices.Contains(atHome, "DEPLOY_NAZGUL") {
		t.Errorf("at home: DEPLOY_NAZGUL missing: %v", atHome)
	}
	if !slices.Contains(atHome, "ASSIGN_ROUTE") {
		t.Errorf("at home: ASSIGN_ROUTE missing: %v", atHome)
	}

	offHome := availableForConfig(nazgul, false)
	if slices.Contains(offHome, "DEPLOY_NAZGUL") {
		t.Errorf("off home: DEPLOY_NAZGUL must be gone: %v", offHome)
	}
	if !slices.Contains(offHome, "ASSIGN_ROUTE") {
		t.Errorf("off home: ASSIGN_ROUTE still expected: %v", offHome)
	}
}

// Movement is uniform: every character (Maia included) gets ASSIGN_ROUTE, plus
// MAIA_ABILITY on top for Maia. (spec §5.2 "all units move via AssignRoute".)
func TestAvailableOrdersForMaia(t *testing.T) {
	maia := map[string]config.UnitConfig{
		"gandalf": {Class: "Maia", Side: "FREE_PEOPLES"},
		"saruman": {Class: "Maia", Side: "SHADOW", MaiaAbilityPaths: []string{"fords-of-isen-to-edoras"}},
		"sauron":  {Class: "Maia", Side: "SHADOW", Indestructible: true},
	}
	for name, cfg := range maia {
		t.Run(name, func(t *testing.T) {
			got := availableForConfig(cfg, false)
			for _, want := range []string{"MAIA_ABILITY", "ASSIGN_ROUTE", "REDIRECT_UNIT"} {
				if !slices.Contains(got, want) {
					t.Errorf("%s missing from %v", want, got)
				}
			}
		})
	}
}

// Every movable class must expose the same movement order so the player learns
// one mechanic. Spot-check a unit from each class.
func TestMovementOrderIsUniform(t *testing.T) {
	for _, cfg := range []config.UnitConfig{
		{Class: "RingBearer", Side: "FREE_PEOPLES"},
		{Class: "FellowshipGuard", Side: "FREE_PEOPLES"},
		{Class: "GondorArmy", Side: "FREE_PEOPLES", CanFortify: true},
		{Class: "UrukHaiLegion", Side: "SHADOW"},
		{Class: "Nazgul", Side: "SHADOW"},
		{Class: "Maia", Side: "FREE_PEOPLES"},
	} {
		if got := availableForConfig(cfg, false); !slices.Contains(got, "ASSIGN_ROUTE") {
			t.Errorf("%s: ASSIGN_ROUTE missing from %v", cfg.Class, got)
		}
	}
}
