package game

// CombatResult holds the outcome of a battle (Section 4.1).
type CombatResult struct {
	AttackerWon   bool
	Damage        int
	NewControl    string
	AttackerPower int
	DefenderPower int
}

// ResolveCombat executes the combat formula from Section 4.1 exactly.
//
// attackers and defenders are value-copy slices; mutations are reflected back
// by the caller via the returned slices.
//
// terrain_bonus:  FORTRESS=+2, MOUNTAINS=+1, others=0
// fortification_bonus: region.Fortified → +2
// ignoresFortress: if ANY attacker has config.IgnoresFortress==true,
//
//	terrain_bonus is skipped (fortification_bonus still applies).
//
// leadership_bonus: each ally co-located with a leader (same side, not the
//
//	leader unit itself) receives +leader.config.LeadershipBonus.
//
// indestructible: newStrength = max(1, current - damage); never DESTROYED.
func ResolveCombat(
	attackers []UnitSnapshot,
	defenders []UnitSnapshot,
	region RegionState,
) (CombatResult, []UnitSnapshot, []UnitSnapshot) {
	anyIgnoresFortress := false
	for _, a := range attackers {
		if a.Config.IgnoresFortress {
			anyIgnoresFortress = true
			break
		}
	}

	tb := terrainBonus(region)
	if anyIgnoresFortress {
		tb = 0
	}
	fb := 0
	if region.Fortified {
		fb = 2
	}

	attackerPower := effectiveStrength(attackers)
	defenderPower := effectiveStrength(defenders) + tb + fb

	result := CombatResult{
		AttackerPower: attackerPower,
		DefenderPower: defenderPower,
	}

	if attackerPower > defenderPower {
		// Only a strict attacker advantage captures the region. Ties stay with
		// the defender, which is why terrain and fortification matter so much.
		result.AttackerWon = true
		result.Damage = attackerPower - defenderPower
		result.NewControl = attackers[0].Config.Side
		defenders = distributeDefenderDamage(defenders, result.Damage)
	} else {
		// each attacker loses 1 strength
		for i := range attackers {
			applyDamage(&attackers[i], 1)
		}
		result.NewControl = region.Control
	}

	return result, attackers, defenders
}

// effectiveStrength computes the total effective strength of a group, applying
// leadership bonuses correctly:
//   - A leader gives +bonus to every co-located ally of the same side that is
//     NOT that leader unit itself.
//   - A leader CAN receive bonus from a different leader in the same group.
func effectiveStrength(units []UnitSnapshot) int {
	// Build a list of (index, bonus) for each leader in the group.
	type leaderEntry struct {
		idx   int
		side  string
		bonus int
	}
	var leaders []leaderEntry
	for i, u := range units {
		if u.Config.Leadership && u.Status == UnitActive {
			leaders = append(leaders, leaderEntry{idx: i, side: u.Config.Side, bonus: u.Config.LeadershipBonus})
		}
	}

	total := 0
	for i, u := range units {
		if u.Status != UnitActive {
			continue
		}
		eff := u.CurrentStrength
		for _, l := range leaders {
			if l.side == u.Config.Side && l.idx != i {
				eff += l.bonus
			}
		}
		total += eff
	}
	return total
}

// terrainBonus returns the terrain defence bonus for the given region (Section 4.1).
func terrainBonus(r RegionState) int {
	switch r.Terrain {
	case "FORTRESS":
		return 2
	case "MOUNTAINS":
		return 1
	default:
		return 0
	}
}

// distributeDefenderDamage applies total damage sequentially across defenders.
// Each defender absorbs damage until destroyed, then remaining damage spills to next.
func distributeDefenderDamage(defenders []UnitSnapshot, damage int) []UnitSnapshot {
	for i := range defenders {
		if damage <= 0 {
			break
		}
		before := defenders[i].CurrentStrength
		applyDamage(&defenders[i], damage)
		absorbed := before - defenders[i].CurrentStrength
		if absorbed < 0 {
			absorbed = 0
		}
		damage -= absorbed
	}
	return defenders
}

// applyDamage reduces a unit's strength by the given amount, respecting the
// indestructible rule (Section 4.1): newStrength = max(1, current - damage).
func applyDamage(u *UnitSnapshot, damage int) {
	if u.Config.Indestructible {
		newStr := u.CurrentStrength - damage
		if newStr < 1 {
			newStr = 1
		}
		u.CurrentStrength = newStr
		// indestructible units are never DESTROYED and never RESPAWNING
	} else {
		u.CurrentStrength -= damage
		if u.CurrentStrength <= 0 {
			u.CurrentStrength = 0
			if u.Config.Respawns {
				u.Status = UnitRespawning
				u.RespawnCounter = u.Config.RespawnTurns
			} else {
				u.Status = UnitDestroyed
			}
		}
	}
}
