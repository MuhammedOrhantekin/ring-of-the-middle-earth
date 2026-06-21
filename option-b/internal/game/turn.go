package game

import (
	"time"

	"ring-of-the-middle-earth/internal/config"
)

// TurnEvent is an event emitted during turn processing, to be published to Kafka.
type TurnEvent struct {
	Topic   string
	Key     string
	Payload map[string]interface{}
}

// TurnInput holds all validated orders collected for this turn.
type TurnInput struct {
	Turn   int
	Orders []Order
}

// TurnOutput holds the new world state and all events to emit after processing.
type TurnOutput struct {
	Cache    WorldStateCache
	Events   []TurnEvent
	GameOver *GameOverEvent
}

// GameOverEvent describes the end of the game (Section 1.2 + Section 6 Step 13).
type GameOverEvent struct {
	Winner string // FREE_PEOPLES | SHADOW | DRAW
	Cause  string
	Turn   int
}

// PathRegistry holds the From/To endpoints for each path, loaded at startup.
// Must be initialised via InitPathRegistry before ProcessTurn is called.
var pathRegistry map[string]config.PathConfig

// InitPathRegistry loads path endpoint data from the game config.
func InitPathRegistry(paths map[string]config.PathConfig) {
	pathRegistry = paths
}

// ProcessTurn executes all 13 steps from Section 6 in order and returns the
// updated cache plus all events to be published to Kafka.
func ProcessTurn(
	input TurnInput,
	cache WorldStateCache,
	graph *Graph,
	hiddenUntilTurn int,
	maxTurns int,
) TurnOutput {
	out := TurnOutput{Cache: deepCopyCache(cache)}
	now := time.Now().UnixMilli()

	// Step 1: Collect all validated orders for this turn.
	// Orders arrive pre-validated from game.orders.validated topic.
	ordersByUnit := indexByUnit(input.Orders)

	// -----------------------------------------------------------------------
	// Step 2: Process AssignRoute and RedirectUnit orders.
	// -----------------------------------------------------------------------
	for unitID, ord := range ordersByUnit {
		u, ok := out.Cache.Units[unitID]
		if !ok {
			continue
		}
		switch ord.OrderType {
		case OrderAssignRoute:
			// AssignRoute starts a fresh path list from the unit's current region.
			u.Route = append([]string(nil), ord.PathIDs...)
			u.RouteIdx = 0
		case OrderRedirectUnit:
			// RedirectUnit replaces the route with a fresh one built from the
			// unit's current position — identical to AssignRoute. The UI shows
			// "Rota Ata" when the unit has no route and "Rotayı Değiştir" when it
			// does, but both simply set a new route from scratch.
			u.Route = append([]string(nil), ord.NewPathIDs...)
			u.RouteIdx = 0
		}
		out.Cache.Units[unitID] = u
	}

	// -----------------------------------------------------------------------
	// Step 3: Process BlockPath and SearchPath orders.
	// A path reverts from BLOCKED if the blocking unit is no longer at its
	// endpoint, or if an enemy FellowshipGuard now contests an endpoint.
	// -----------------------------------------------------------------------

	// First: revert any BLOCKED path whose hold no longer stands. Two cases:
	//   (a) the blocking unit left its endpoint or was destroyed (spec §5
	//       "blocking requires presence"); or
	//   (b) an enemy FellowshipGuard occupies an endpoint — a guard denies the
	//       Nazgul a *permanent* block (spec §5 / §7.1); the Nazgul must defeat
	//       the guard first, so the block cannot stand while the guard is there.
	for pathID, ps := range out.Cache.Paths {
		if ps.Status != PathBlocked || ps.BlockedBy == "" {
			continue
		}
		blocker, exists := out.Cache.Units[ps.BlockedBy]
		pc, pcOk := pathRegistry[pathID]

		blockerGone := !exists || blocker.Status != UnitActive ||
			(pcOk && blocker.CurrentRegion != pc.From && blocker.CurrentRegion != pc.To)
		guardContests := exists && pcOk &&
			enemyGuardAtEndpoints(out.Cache.Units, blocker.Config.Side, pc)

		if blockerGone || guardContests {
			ps.Status = PathOpen
			ps.BlockedBy = ""
			out.Cache.Paths[pathID] = ps
		}
	}

	// Track newly BLOCKED paths this turn — affected units skip auto-advance
	// in Step 7 and do NOT receive RouteBlocked (spec §6 Step 3).
	newlyBlocked := map[string]bool{}

	// Then: apply new BlockPath and SearchPath orders.
	for unitID, ord := range ordersByUnit {
		u, ok := out.Cache.Units[unitID]
		if !ok || u.Status != UnitActive {
			continue
		}
		switch ord.OrderType {
		case OrderBlockPath:
			// Spec §5.3: unit must be at one of the path's endpoint regions.
			pc, pcOk := pathRegistry[ord.PathID]
			if !pcOk || (u.CurrentRegion != pc.From && u.CurrentRegion != pc.To) {
				continue
			}
			// Spec §5 / Player Guide: a FellowshipGuard stationed at either
			// endpoint denies a Nazgul a permanent block — it must defeat the
			// guard first. The block silently fails (path keeps its status).
			if enemyGuardAtEndpoints(out.Cache.Units, u.Config.Side, pc) {
				continue
			}
			ps := out.Cache.Paths[ord.PathID]
			ps.Status = PathBlocked
			ps.BlockedBy = unitID
			out.Cache.Paths[ord.PathID] = ps
			newlyBlocked[ord.PathID] = true
			// For each newly BLOCKED path: emit RouteCompromised for all units
			// that have this path in their route.
			for uid, unit := range out.Cache.Units {
				if routeContains(unit.Route, ord.PathID) {
					out.Events = append(out.Events, TurnEvent{
						Topic: "game.events.unit",
						Key:   uid,
						Payload: map[string]interface{}{
							"type":      "RouteCompromised",
							"unitId":    uid,
							"pathId":    ord.PathID,
							"turn":      input.Turn,
							"timestamp": now,
						},
					})
				}
			}

		case OrderSearchPath:
			ps := out.Cache.Paths[ord.PathID]
			if ps.SurveillanceLevel < 3 {
				ps.SurveillanceLevel++
			}
			if ps.Status == PathOpen {
				ps.Status = PathThreatened
			}
			out.Cache.Paths[ord.PathID] = ps
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.path",
				Key:   ord.PathID,
				Payload: map[string]interface{}{
					"type":              "PathStatusChanged",
					"pathId":            ord.PathID,
					"newStatus":         string(ps.Status),
					"surveillanceLevel": ps.SurveillanceLevel,
					"turn":              input.Turn,
					"timestamp":         now,
				},
			})
		}
	}

	// -----------------------------------------------------------------------
	// Step 4: Process ReinforceRegion and DeployNazgul orders.
	// ReinforceRegion is standard movement — one hop to an adjacent region
	// (spec §5). DeployNazgul is the Nazgul's special long-range deployment,
	// so it may place the unit at any region.
	// -----------------------------------------------------------------------
	for unitID, ord := range ordersByUnit {
		u, ok := out.Cache.Units[unitID]
		if !ok || u.Status != UnitActive {
			continue
		}
		switch ord.OrderType {
		case OrderReinforceRegion:
			// Standard movement only reaches a directly adjacent region.
			if graph.Distance(u.CurrentRegion, ord.TargetRegion) != 1 {
				continue
			}
			from := u.CurrentRegion
			u.CurrentRegion = ord.TargetRegion
			out.Cache.Units[unitID] = u
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.unit",
				Key:   unitID,
				Payload: map[string]interface{}{
					"type":      "UnitMoved",
					"unitId":    unitID,
					"from":      from,
					"to":        ord.TargetRegion,
					"turn":      input.Turn,
					"timestamp": now,
				},
			})
		case OrderDeployNazgul:
			// Deploy is the long-range *initial* placement and is valid only
			// from the Nazgul's home (start) region — true at game start and
			// again right after a respawn returns it home. Once on the map the
			// Nazgul must route to its target (Step 7), so it can no longer
			// teleport onto a detected Ring Bearer.
			if u.Config.Class == "Nazgul" && u.CurrentRegion == u.Config.StartRegion {
				from := u.CurrentRegion
				u.CurrentRegion = ord.TargetRegion
				out.Cache.Units[unitID] = u
				out.Events = append(out.Events, TurnEvent{
					Topic: "game.events.unit",
					Key:   unitID,
					Payload: map[string]interface{}{
						"type":      "UnitMoved",
						"unitId":    unitID,
						"from":      from,
						"to":        ord.TargetRegion,
						"turn":      input.Turn,
						"timestamp": now,
					},
				})
			}
		}
	}

	// -----------------------------------------------------------------------
	// Step 5: Process FortifyRegion. Sets fortified=true, fortifyTurns=2.
	// Only units with config.CanFortify==true may fortify (GondorArmy).
	// -----------------------------------------------------------------------
	for unitID, ord := range ordersByUnit {
		if ord.OrderType != OrderFortifyRegion {
			continue
		}
		u, ok := out.Cache.Units[unitID]
		if !ok || u.Status != UnitActive || !u.Config.CanFortify {
			continue
		}
		r := out.Cache.Regions[u.CurrentRegion]
		r.Fortified = true
		r.FortifyTurns = 2
		out.Cache.Regions[u.CurrentRegion] = r
	}

	// -----------------------------------------------------------------------
	// Step 6: Process MaiaAbility orders.
	// Ability dispatch is determined by reading config fields, never by ID.
	//   Gandalf  → config.MaiaAbilityPaths==[] AND config.Side=="FREE_PEOPLES"
	//              → OpenPath: path becomes TEMPORARILY_OPEN for 2 turns.
	//   Saruman  → config.MaiaAbilityPaths non-empty
	//              → CorruptPath: path.surveillanceLevel=3 permanently.
	//   Sauron   → passive, no order needed, handled in Step 12.
	// -----------------------------------------------------------------------
	for unitID, ord := range ordersByUnit {
		if ord.OrderType != OrderMaiaAbility {
			continue
		}
		u, ok := out.Cache.Units[unitID]
		if !ok || u.Status != UnitActive || !u.Config.Maia || u.Disabled {
			continue
		}
		// Cooldown check (§3.5): ability rejected while CooldownCounter > 0.
		if u.CooldownCounter > 0 {
			continue
		}
		// Endpoint check (§3.5): caster must be at one of the target path's endpoints.
		pc, pcOk := pathRegistry[ord.TargetPathID]
		if !pcOk {
			continue
		}
		if u.CurrentRegion != pc.From && u.CurrentRegion != pc.To {
			continue
		}

		ps := out.Cache.Paths[ord.TargetPathID]

		if len(u.Config.MaiaAbilityPaths) == 0 && u.Config.Side == "FREE_PEOPLES" {
			// Gandalf — OpenPath. Spec §3.5: target path must currently be BLOCKED.
			if ps.Status != PathBlocked {
				continue
			}
			ps.Status = PathTemporarilyOpen
			ps.TempOpenTurns = 2
			u.CooldownCounter = u.Config.Cooldown
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.path",
				Key:   ord.TargetPathID,
				Payload: map[string]interface{}{
					"type":          "PathStatusChanged",
					"pathId":        ord.TargetPathID,
					"newStatus":     string(PathTemporarilyOpen),
					"tempOpenTurns": 2,
					"turn":          input.Turn,
					"timestamp":     now,
				},
			})
		} else if len(u.Config.MaiaAbilityPaths) > 0 {
			// Saruman — CorruptPath. Spec §3.5: target must be in MaiaAbilityPaths.
			allowed := false
			for _, p := range u.Config.MaiaAbilityPaths {
				if p == ord.TargetPathID {
					allowed = true
					break
				}
			}
			if !allowed {
				continue
			}
			ps.SurveillanceLevel = 3
			u.CooldownCounter = u.Config.Cooldown
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.path",
				Key:   ord.TargetPathID,
				Payload: map[string]interface{}{
					"type":      "PathCorrupted",
					"pathId":    ord.TargetPathID,
					"turn":      input.Turn,
					"timestamp": now,
				},
			})
		}

		out.Cache.Paths[ord.TargetPathID] = ps
		out.Cache.Units[unitID] = u
	}

	// -----------------------------------------------------------------------
	// Step 7: Auto-advance all units with assigned routes (Ring Bearer included).
	//
	// path.cost = number of turns required to traverse that path segment.
	// Each turn: decrement TraversalTurnsLeft. When it reaches 0 the unit
	// arrives at the destination and advances to the next path in its route.
	//
	// BLOCKED → unit stays; RouteBlocked emitted (traversal counter NOT decremented).
	// OPEN | THREATENED | TEMPORARILY_OPEN → decrement traversal counter.
	//   TraversalTurnsLeft hits 0 → unit arrives, RouteIdx advances.
	// Route complete → RouteComplete emitted.
	// Ring Bearer arrival: RingBearerMoved → game.ring.position (Light Side only).
	//   surveillanceLevel>=1 AND turn>hidden → exposed=true,
	//   RingBearerSpotted → game.ring.detection (Dark Side only).
	// -----------------------------------------------------------------------
	ringBearerExposed := false

	for unitID, u := range out.Cache.Units {
		if u.Status != UnitActive || len(u.Route) == 0 || u.RouteIdx >= len(u.Route) {
			continue
		}
		nextPathID := u.Route[u.RouteIdx]
		ps := out.Cache.Paths[nextPathID]
		if ps.Status == PathBlocked {
			// Spec §6 Step 3: newly BLOCKED this turn → already emitted
			// RouteCompromised; skip auto-advance silently.
			if newlyBlocked[nextPathID] {
				continue
			}
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.unit",
				Key:   unitID,
				Payload: map[string]interface{}{
					"type":      "RouteBlocked",
					"unitId":    unitID,
					"pathId":    nextPathID,
					"turn":      input.Turn,
					"timestamp": now,
				},
			})
			continue
		}

		pc, ok := pathRegistry[nextPathID]
		if !ok {
			continue
		}

		// The unit must actually sit at an endpoint of its next path. For a
		// well-formed route this always holds (consecutive paths share the
		// region the unit just arrived at; a mid-traversal unit waits at the
		// origin endpoint). A route disconnected from the unit's position is
		// skipped rather than teleporting the unit to a far endpoint — this
		// matters now that Nazgul move via routes too.
		if u.CurrentRegion != pc.From && u.CurrentRegion != pc.To {
			continue
		}

		// Initialise traversal counter when unit first enters this path.
		if u.TraversalTurnsLeft == 0 {
			u.TraversalTurnsLeft = pc.Cost
		}
		u.TraversalTurnsLeft--

		if u.TraversalTurnsLeft > 0 {
			// Still traversing — unit stays in current region this turn.
			out.Cache.Units[unitID] = u
			continue
		}

		// TraversalTurnsLeft == 0 → unit arrives at destination.
		from := u.CurrentRegion
		var to string
		if u.CurrentRegion == pc.From {
			to = pc.To
		} else {
			to = pc.From
		}
		u.CurrentRegion = to
		u.RouteIdx++
		u.TraversalTurnsLeft = 0 // reset for next path segment

		if u.Config.Class == "RingBearer" {
			// trueRegion is held only in LightView — never on shared topics.
			out.Cache.LightView.RingBearerRegion = to
			out.Cache.LightView.RouteIdx = u.RouteIdx

			// Surveillance exposure: path had surveillanceLevel>=1 AND not hidden.
			if CheckSurveillanceExposure(ps, input.Turn, hiddenUntilTurn) {
				ringBearerExposed = true
				out.Events = append(out.Events, TurnEvent{
					Topic: "game.ring.detection",
					Key:   "SHADOW",
					Payload: map[string]interface{}{
						"type":      "RingBearerSpotted",
						"pathId":    nextPathID,
						"regionId":  to,
						"turn":      input.Turn,
						"timestamp": out.Cache.TurnStartedAt,
					},
				})
			}
			// RingBearerMoved → Light Side only (every advance).
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.ring.position",
				Key:   "FREE_PEOPLES",
				Payload: map[string]interface{}{
					"type":       "RingBearerMoved",
					"trueRegion": to,
					"turn":       input.Turn,
					"timestamp":  now,
				},
			})
		} else {
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.unit",
				Key:   unitID,
				Payload: map[string]interface{}{
					"type":      "UnitMoved",
					"unitId":    unitID,
					"from":      from,
					"to":        to,
					"turn":      input.Turn,
					"timestamp": now,
				},
			})
		}

		if u.RouteIdx >= len(u.Route) {
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.unit",
				Key:   unitID,
				Payload: map[string]interface{}{
					"type":      "RouteComplete",
					"unitId":    unitID,
					"region":    to,
					"turn":      input.Turn,
					"timestamp": now,
				},
			})
		}

		out.Cache.Units[unitID] = u
	}

	// -----------------------------------------------------------------------
	// Step 8: Process AttackRegion orders.
	// Group all AttackRegion orders by targetRegion so each battle is resolved
	// exactly once (not once per attacking unit).
	// If Isengard falls to FREE_PEOPLES: disable Saruman permanently.
	// -----------------------------------------------------------------------
	type battle struct {
		targetRegion string
		attackerSide string
	}
	resolvedBattles := map[string]bool{}

	for unitID, ord := range ordersByUnit {
		if ord.OrderType != OrderAttackRegion {
			continue
		}
		if resolvedBattles[ord.TargetRegion] {
			continue // this battle was already resolved this turn
		}
		u, ok := out.Cache.Units[unitID]
		if !ok || u.Status != UnitActive {
			continue
		}
		resolvedBattles[ord.TargetRegion] = true

		region := out.Cache.Regions[ord.TargetRegion]

		// Collect all units attacking this target this turn (same side, same order).
		var attackers, defenders []UnitSnapshot
		for uid, unit := range out.Cache.Units {
			if unit.Status != UnitActive {
				continue
			}
			if unit.CurrentRegion == ord.TargetRegion {
				defenders = append(defenders, unit)
			} else {
				ao, hasOrder := ordersByUnit[uid]
				if hasOrder &&
					ao.OrderType == OrderAttackRegion &&
					ao.TargetRegion == ord.TargetRegion &&
					unit.Config.Side == u.Config.Side {
					attackers = append(attackers, unit)
				}
			}
		}
		if len(attackers) == 0 {
			continue
		}
		// An UNDEFENDED enemy region is still capturable: ResolveCombat runs with
		// no defenders, so defender_power = terrain_bonus + fortification_bonus
		// (sum of zero defenders). If the attackers beat that, control flips —
		// without this an empty enemy city could never be taken (spec §4.1
		// formula naturally handles zero defenders).

		combatResult, updatedAttackers, updatedDefenders := ResolveCombat(attackers, defenders, region)

		out.Events = append(out.Events, TurnEvent{
			Topic: "game.events.region",
			Key:   ord.TargetRegion,
			Payload: map[string]interface{}{
				"type":        "BattleResolved",
				"regionId":    ord.TargetRegion,
				"attackerWon": combatResult.AttackerWon,
				"turn":        input.Turn,
				"timestamp":   now,
			},
		})

		// Write updated unit states back.
		for _, a := range updatedAttackers {
			out.Cache.Units[a.UnitID] = a
		}
		for _, d := range updatedDefenders {
			out.Cache.Units[d.UnitID] = d
		}

		if combatResult.AttackerWon {
			region.Control = combatResult.NewControl
			out.Cache.Regions[ord.TargetRegion] = region
			out.Events = append(out.Events, TurnEvent{
				Topic: "game.events.region",
				Key:   ord.TargetRegion,
				Payload: map[string]interface{}{
					"type":          "RegionControlChanged",
					"regionId":      ord.TargetRegion,
					"newController": combatResult.NewControl,
					"turn":          input.Turn,
					"timestamp":     now,
				},
			})

			// If a Maia unit's start region falls to FREE_PEOPLES, disable that Maia
			// permanently. Saruman is identified solely by config fields:
			// class=Maia, side=SHADOW, non-empty MaiaAbilityPaths, StartRegion==targetRegion.
			// No unit ID or region ID string literal is used.
			if combatResult.NewControl == "FREE_PEOPLES" {
				for uid, unit := range out.Cache.Units {
					if unit.Config.Class == "Maia" &&
						unit.Config.Side == "SHADOW" &&
						len(unit.Config.MaiaAbilityPaths) > 0 &&
						unit.Config.StartRegion == ord.TargetRegion {
						unit.Disabled = true
						out.Cache.Units[uid] = unit
					}
				}
			}
		}
	}

	// -----------------------------------------------------------------------
	// Step 9: Decrement TEMPORARILY_OPEN timers.
	// Timer=0 and blocker present → BLOCKED.
	// Timer=0 and no blocker → OPEN.
	// -----------------------------------------------------------------------
	for pathID, ps := range out.Cache.Paths {
		if ps.Status != PathTemporarilyOpen {
			continue
		}
		ps.TempOpenTurns--
		if ps.TempOpenTurns <= 0 {
			ps.TempOpenTurns = 0
			if ps.BlockedBy != "" {
				ps.Status = PathBlocked
			} else {
				ps.Status = PathOpen
			}
		}
		out.Cache.Paths[pathID] = ps
	}

	// -----------------------------------------------------------------------
	// Step 10: Decrement fortification timers. Timer=0 → fortification expires.
	// -----------------------------------------------------------------------
	for regionID, r := range out.Cache.Regions {
		if !r.Fortified {
			continue
		}
		r.FortifyTurns--
		if r.FortifyTurns <= 0 {
			r.Fortified = false
			r.FortifyTurns = 0
		}
		out.Cache.Regions[regionID] = r
	}

	// -----------------------------------------------------------------------
	// Step 11: Decrement respawn and cooldown counters.
	// RespawnTurns=0 → unit returns to home region at full strength.
	// -----------------------------------------------------------------------
	for unitID, u := range out.Cache.Units {
		if u.CooldownCounter > 0 {
			u.CooldownCounter--
		}
		if u.Status == UnitRespawning {
			u.RespawnCounter--
			if u.RespawnCounter <= 0 {
				u.Status = UnitActive
				u.CurrentRegion = u.Config.StartRegion
				u.CurrentStrength = u.Config.Strength
				u.RespawnCounter = 0
			}
		}
		out.Cache.Units[unitID] = u
	}

	// -----------------------------------------------------------------------
	// Step 12: Run detection check (suppressed if turn <= hidden-until-turn).
	// Sauron passive is evaluated inside RunDetection.
	// -----------------------------------------------------------------------
	detResult := RunDetection(out.Cache, graph, input.Turn, hiddenUntilTurn)
	if detResult.Exposed {
		ringBearerExposed = true
		out.Cache.DarkView.LastDetectedRegion = detResult.DetectedRegion
		out.Cache.DarkView.LastDetectedTurn = input.Turn
		out.Events = append(out.Events, TurnEvent{
			Topic: "game.ring.detection",
			Key:   "SHADOW",
			Payload: map[string]interface{}{
				"type":      "RingBearerDetected",
				"regionId":  detResult.DetectedRegion,
				"turn":      input.Turn,
				"timestamp": out.Cache.TurnStartedAt,
			},
		})
	}

	// -----------------------------------------------------------------------
	// Step 13: Evaluate win conditions (Section 1.2).
	// DestroyRing must have been submitted this turn for Light Side to win.
	// Emit WorldStateSnapshot. Reset exposed=false (implicit — it is
	// turn-scoped and re-evaluated fresh each turn).
	// -----------------------------------------------------------------------
	destroyRingSubmitted := false
	for _, ord := range input.Orders {
		if ord.OrderType == OrderDestroyRing {
			destroyRingSubmitted = true
			break
		}
	}

	gameOver := evaluateWinConditions(out.Cache, input.Turn, maxTurns, ringBearerExposed, destroyRingSubmitted)
	if gameOver != nil {
		// Only record the result here. The engine publishes GameOver exactly
		// once via a dedicated transactional producer (engine.EmitGameOver,
		// spec §13 / K6). Adding it to out.Events would publish a SECOND copy
		// through the ordinary (non-transactional) producer, defeating EOS.
		out.GameOver = gameOver
		// Persist the outcome in the cache so /game/state reports game-over even
		// if the live GameOver SSE event is dropped (followers also learn it
		// from the broadcast topic via the cacheUpdater).
		out.Cache.Winner = gameOver.Winner
		out.Cache.WinCause = gameOver.Cause
	}

	// Emit WorldStateSnapshot to game.broadcast (Ring Bearer region stripped
	// before delivery to Dark Side by the EventRouter — Section 30).
	regionIDs := make([]interface{}, 0, len(out.Cache.Regions))
	for id := range out.Cache.Regions {
		regionIDs = append(regionIDs, id)
	}
	unitIDs := make([]interface{}, 0, len(out.Cache.Units))
	for id := range out.Cache.Units {
		unitIDs = append(unitIDs, id)
	}
	out.Events = append(out.Events, TurnEvent{
		Topic: "game.broadcast",
		Key:   "",
		Payload: map[string]interface{}{
			"type":      "WorldStateSnapshot",
			"turn":      input.Turn,
			"regions":   regionIDs,
			"units":     unitIDs,
			"timestamp": out.Cache.TurnStartedAt,
		},
	})

	out.Cache.Turn = input.Turn + 1
	return out
}

// evaluateWinConditions checks all win/draw conditions from Section 1.2.
//
// Light Side wins when ALL THREE are true at the same turn end:
//  1. Ring Bearer is in mount-doom
//  2. A DestroyRing order was submitted this turn
//  3. No Dark Side unit is present in mount-doom
//
// Dark Side wins when BOTH are true:
//  1. Any Nazgul occupies the same region as the Ring Bearer
//  2. exposed == true this turn
//
// Draw: after maxTurns with no winner.
func evaluateWinConditions(
	cache WorldStateCache,
	turn, maxTurns int,
	exposed bool,
	destroyRingSubmitted bool,
) *GameOverEvent {
	rbRegion := cache.LightView.RingBearerRegion

	// Light Side win check: Ring Bearer must be at the RING_DESTRUCTION_SITE region.
	// Identified via config.SpecialRole — no region ID hardcoded.
	rbRegionCfg := cache.Regions[rbRegion]
	atDestructionSite := rbRegionCfg.SpecialRole == "RING_DESTRUCTION_SITE"

	if atDestructionSite && destroyRingSubmitted {
		darkAtDoom := false
		for _, u := range cache.Units {
			if u.Config.Side == "SHADOW" && u.CurrentRegion == rbRegion && u.Status == UnitActive {
				darkAtDoom = true
				break
			}
		}
		if !darkAtDoom {
			return &GameOverEvent{Winner: "FREE_PEOPLES", Cause: "RING_DESTROYED", Turn: turn}
		}
	}

	// Dark Side win check.
	if exposed {
		for _, u := range cache.Units {
			if u.Config.Class == "Nazgul" && u.Status == UnitActive && u.CurrentRegion == rbRegion {
				return &GameOverEvent{Winner: "SHADOW", Cause: "RING_BEARER_CAPTURED", Turn: turn}
			}
		}
	}

	// Draw.
	if turn >= maxTurns {
		return &GameOverEvent{Winner: "DRAW", Cause: "MAX_TURNS_REACHED", Turn: turn}
	}

	return nil
}

// indexByUnit maps unitId → order. Last order wins if duplicates exist;
// duplicate detection happens in Topology 1 validation before this stage.
func indexByUnit(orders []Order) map[string]Order {
	m := make(map[string]Order, len(orders))
	for _, o := range orders {
		m[o.UnitID] = o
	}
	return m
}

// enemyGuardAtEndpoints reports whether an active FellowshipGuard from the
// side opposing blockerSide occupies either endpoint of path pc. Spec §5:
// "A FellowshipGuard stationed at a path endpoint prevents a Nazgul from
// permanently blocking that path — the Nazgul must defeat the guard first."
// Selection is driven entirely by config fields (class + side), never by a
// unit-ID string literal (spec §1, B1).
func enemyGuardAtEndpoints(units map[string]UnitSnapshot, blockerSide string, pc config.PathConfig) bool {
	for _, u := range units {
		if u.Status != UnitActive || u.Config.Class != "FellowshipGuard" {
			continue
		}
		if u.Config.Side == blockerSide {
			continue
		}
		if u.CurrentRegion == pc.From || u.CurrentRegion == pc.To {
			return true
		}
	}
	return false
}

// routeContains reports whether pathID appears anywhere in route.
func routeContains(route []string, pathID string) bool {
	for _, p := range route {
		if p == pathID {
			return true
		}
	}
	return false
}

// deepCopyCache returns a new WorldStateCache with independent map copies.
func deepCopyCache(c WorldStateCache) WorldStateCache {
	units := make(map[string]UnitSnapshot, len(c.Units))
	for k, v := range c.Units {
		v.Route = append([]string(nil), v.Route...)
		units[k] = v
	}
	regions := make(map[string]RegionState, len(c.Regions))
	for k, v := range c.Regions {
		regions[k] = v
	}
	paths := make(map[string]PathState, len(c.Paths))
	for k, v := range c.Paths {
		paths[k] = v
	}
	lv := c.LightView
	lv.AssignedRoute = append([]string(nil), c.LightView.AssignedRoute...)
	return WorldStateCache{
		Turn:          c.Turn,
		TurnStartedAt: c.TurnStartedAt,
		Units:         units,
		Regions:       regions,
		Paths:         paths,
		UnitConfigs:   c.UnitConfigs,
		LightView:     lv,
		DarkView:      c.DarkView,
		Winner:        c.Winner,
		WinCause:      c.WinCause,
	}
}
