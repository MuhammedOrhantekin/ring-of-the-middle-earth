package engine

import (
	"time"

	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
)

// PublishWorldState writes one snapshot record per unit / path / region
// plus the session counter so the Streams KTables stay populated and
// every engine instance can rebuild its WorldStateCache from Kafka on
// restart (spec §26, §29).
//
// Called once on /game/start and after every turn from the engine
// goroutine. The records are committed atomically so read_committed
// consumers never observe a partial reset/turn snapshot.
func PublishWorldState(p kafka.ProducerAPI, c game.WorldStateCache) error {
	return p.WithTransaction(func() error {
		return publishWorldStateRecords(p, c)
	})
}

func publishWorldStateRecords(p kafka.ProducerAPI, c game.WorldStateCache) error {
	now := time.Now().UnixMilli()

	for id, u := range c.Units {
		// Spec §5.2: the Ring Bearer's true region must NEVER appear on a
		// shared topic. game.events.unit fans out to both sides, so the
		// Ring Bearer snapshot is published with an empty currentRegion and
		// no route. The true position travels only on game.ring.position
		// (Light Side only) via RingBearerMoved.
		if u.Config.Class == "RingBearer" {
			u.CurrentRegion = ""
			u.Route = nil
			u.RouteIdx = 0
		}
		rec := unitSnapshotRecord(u, c.Turn, now)
		if err := p.ProduceAs(kafka.TopicEventsUnit, "UnitSnapshot", id, rec); err != nil {
			return err
		}
	}
	for id, pth := range c.Paths {
		rec := pathStateRecord(pth, c.Turn, now)
		if err := p.ProduceAs(kafka.TopicEventsPath, "PathState", id, rec); err != nil {
			return err
		}
	}
	for id, r := range c.Regions {
		rec := regionStateRecord(r, c.Turn, now)
		if err := p.ProduceAs(kafka.TopicEventsRegion, "RegionState", id, rec); err != nil {
			return err
		}
	}

	// Session/current turn (log-compacted topic, key="current").
	// timestamp doubles as the turn-start anchor for the UI countdown —
	// followers patch cache.TurnStartedAt from this field.
	turnStarted := c.TurnStartedAt
	if turnStarted == 0 {
		turnStarted = now
	}
	session := map[string]any{
		"gameId":      "rotr",
		"currentTurn": c.Turn,
		"phase":       "RUNNING",
		"timestamp":   turnStarted,
	}
	if err := p.Produce(kafka.TopicSession, "current", session); err != nil {
		return err
	}
	return nil
}

// PublishTurnEvents emits the per-turn events produced by ProcessTurn.
// Each event's schema is selected from its topic + payload shape since
// game.TurnEvent itself doesn't carry a schema name — multi-record
// topics (broadcast, events.*) need the explicit name.
func PublishTurnEvents(p kafka.ProducerAPI, events []game.TurnEvent) error {
	for _, ev := range events {
		name := schemaNameForEvent(ev)
		if name == "" {
			if err := p.Produce(ev.Topic, ev.Key, ev.Payload); err != nil {
				return err
			}
			continue
		}
		if err := p.ProduceAs(ev.Topic, name, ev.Key, ev.Payload); err != nil {
			return err
		}
	}
	return nil
}

// schemaNameForEvent maps a TurnEvent to the Avro record name to use
// for encoding. Returns "" for single-schema topics (which use the
// default latest-schema lookup).
func schemaNameForEvent(ev game.TurnEvent) string {
	has := func(k string) bool { _, ok := ev.Payload[k]; return ok }
	switch ev.Topic {
	case kafka.TopicEventsUnit:
		if has("from") && has("to") {
			return "UnitMoved"
		}
		if has("region") {
			return "RouteComplete"
		}
		if has("pathId") {
			// RouteBlocked and RouteCompromised both have pathId + unitId.
			if t, _ := ev.Payload["type"].(string); t == "RouteCompromised" {
				return "RouteCompromised"
			}
			return "RouteBlocked"
		}
		return "UnitSnapshot"
	case kafka.TopicEventsPath:
		if has("newStatus") {
			return "PathStatusChanged"
		}
		if has("surveillanceLevel") {
			return "PathState"
		}
		return "PathCorrupted"
	case kafka.TopicEventsRegion:
		if has("attackerWon") {
			return "BattleResolved"
		}
		if has("newController") {
			return "RegionControlChanged"
		}
		return "RegionState"
	case kafka.TopicBroadcast:
		if has("winner") {
			return "GameOver"
		}
		return "WorldStateSnapshot"
	case kafka.TopicRingDetection:
		if has("pathId") {
			return "RingBearerSpotted"
		}
		return "RingBearerDetected"
	}
	return ""
}

func unitSnapshotRecord(u game.UnitSnapshot, turn int, ts int64) map[string]any {
	// hamba/avro expects arrays in generic records as []any, so convert the
	// route slice before handing the map to the codec.
	route := make([]any, len(u.Route))
	for i, r := range u.Route {
		route[i] = r
	}
	return map[string]any{
		"unitId":             u.UnitID,
		"side":               u.Config.Side,
		"unitClass":          u.Config.Class,
		"currentRegion":      u.CurrentRegion,
		"currentStrength":    u.CurrentStrength,
		"status":             string(u.Status),
		"cooldownCounter":    u.CooldownCounter,
		"respawnCounter":     u.RespawnCounter,
		"disabled":           u.Disabled,
		"route":              route,
		"routeIdx":           u.RouteIdx,
		"traversalTurnsLeft": u.TraversalTurnsLeft,
		"turn":               turn,
		"timestamp":          ts,
	}
}

func pathStateRecord(p game.PathState, turn int, ts int64) map[string]any {
	// PathState is an upsert keyed by pathId; later records replace older KTable
	// entries and keep validation/enrichment state current.
	return map[string]any{
		"pathId":            p.PathID,
		"status":            string(p.Status),
		"surveillanceLevel": p.SurveillanceLevel,
		"tempOpenTurns":     p.TempOpenTurns,
		"blockedBy":         p.BlockedBy,
		"turn":              turn,
		"timestamp":         ts,
	}
}

func regionStateRecord(r game.RegionState, turn int, ts int64) map[string]any {
	// Region snapshots carry only mutable tactical state. Static labels/terrain
	// come from config/map.conf on startup.
	return map[string]any{
		"regionId":     r.RegionID,
		"control":      r.Control,
		"threatLevel":  r.ThreatLevel,
		"fortified":    r.Fortified,
		"fortifyTurns": r.FortifyTurns,
		"turn":         turn,
		"timestamp":    ts,
	}
}
