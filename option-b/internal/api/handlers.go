package api

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"ring-of-the-middle-earth/internal/cache"
	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/engine"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
)

// Handlers implements the spec §34 endpoint table (except /events and
// the /analysis/* pair, which live in sse.go and analysis.go).
type Handlers struct {
	Cache       *cache.Manager
	Producer    kafka.ProducerAPI
	TxnProducer kafka.ProducerAPI
	Cfg         *config.GameConfig

	// 1 once Kafka is connected and producer transactions are initialised.
	Ready *atomic.Bool
}

// POST /game/start
// Body: {"mode": "HVH"}
// Effect: publish the initial WorldStateCache snapshot (turn=0) so every
// Streams KTable + every engine instance has full state from a known
// baseline.
func (h *Handlers) GameStart(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		body.Mode = "HVH"
	}

	// /game/start is the authoritative reset point — always reseed from
	// config so every Streams KTable + every engine instance gets a known
	// baseline. Partial caches (e.g. 13 units but 0 paths from an earlier
	// crash) would otherwise leave the cluster permanently incomplete.
	snap := seedInitialCache(h.Cfg)
	snapshotProducer := h.TxnProducer
	if snapshotProducer == nil {
		snapshotProducer = h.Producer
	}
	if err := engine.PublishWorldState(snapshotProducer, snap); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	h.Cache.Apply(snap)

	// Anchor the Ring Bearer's start position on the Light-only
	// game.ring.position topic (spec §5.2). game.events.unit no longer
	// carries the true region, so followers and a post-failover leader
	// recover the turn-0 position only from here.
	rbMoved := map[string]any{
		"trueRegion": snap.LightView.RingBearerRegion,
		"turn":       0,
		"timestamp":  time.Now().UnixMilli(),
	}
	if err := h.Producer.Produce(kafka.TopicRingPosition, "FREE_PEOPLES", rbMoved); err != nil {
		// non-fatal — Light Side still learns the position from the first
		// RingBearerMoved once the Ring Bearer advances.
	}

	// Broadcast a SessionReset so Topology 1 clears its DuplicateGuard
	// store — without this, the stale "unit@turn=0" entries from the
	// previous play block every new order with DUPLICATE_UNIT_ORDER.
	reset := map[string]any{
		"type":      "SessionReset",
		"turn":      0,
		"timestamp": time.Now().UnixMilli(),
	}
	var resetErr error
	if h.TxnProducer != nil {
		resetErr = h.TxnProducer.WithTransaction(func() error {
			return h.TxnProducer.ProduceAs(kafka.TopicBroadcast, "SessionReset", "reset", reset)
		})
	} else {
		resetErr = h.Producer.ProduceAs(kafka.TopicBroadcast, "SessionReset", "reset", reset)
	}
	if resetErr != nil {
		// non-fatal — game still starts, just may get DUPLICATE errors
		// until the next turn advances
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":   true,
		"mode": body.Mode,
		"turn": snap.Turn,
	})
}

// POST /order
// Body: game.Order JSON
// Effect: publish to game.orders.raw; Streams Topology 1 validates;
// engine consumes the validated record on game.orders.validated.
func (h *Handlers) SubmitOrder(w http.ResponseWriter, r *http.Request) {
	var ord game.Order
	if err := json.NewDecoder(r.Body).Decode(&ord); err != nil {
		http.Error(w, "invalid order JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	// Payload bytes for Topology 1's PayloadParser convention (JSON).
	// The outer Avro record is fixed; the inner payload stays flexible per
	// order type so new order parameters do not require a new raw-order schema.
	payloadBytes, _ := json.Marshal(map[string]any{
		"pathIds":      ord.PathIDs,
		"newPathIds":   ord.NewPathIDs,
		"pathId":       ord.PathID,
		"targetPathId": ord.TargetPathID,
		"targetRegion": ord.TargetRegion,
	})
	record := map[string]any{
		"playerId":  ord.PlayerID,
		"unitId":    ord.UnitID,
		"orderType": string(ord.OrderType),
		"payload":   payloadBytes,
		"turn":      ord.Turn,
		"timestamp": nowMillis(),
	}
	if err := h.Producer.Produce(kafka.TopicOrdersRaw, ord.PlayerID, record); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true})
}

// POST /game/end-turn
// Either player may invoke this. Publishes a TurnAdvanceRequest control
// message to game.broadcast — the leader engine picks it up and runs
// ProcessTurn immediately instead of waiting for the safety-net ticker.
func (h *Handlers) EndTurn(w http.ResponseWriter, r *http.Request) {
	record := map[string]any{
		"type":      "TurnAdvanceRequest",
		"turn":      h.Cache.Snapshot().Turn,
		"timestamp": time.Now().UnixMilli(),
	}
	if err := h.Producer.ProduceAs(kafka.TopicBroadcast, "TurnAdvanceRequest", "tick", record); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

// GET /game/state?playerId=LIGHT|DARK
// Returns the cache, with the Ring Bearer position blanked for Dark.
func (h *Handlers) GameState(w http.ResponseWriter, r *http.Request) {
	side := normalizeSide(r.URL.Query().Get("playerId"))
	snap := h.Cache.Snapshot()

	if side == "DARK" {
		// Blank Ring Bearer position in every layer Dark Side might read.
		for id, u := range snap.Units {
			if u.Config.Class == "RingBearer" {
				u.CurrentRegion = ""
				u.Route = nil
				u.RouteIdx = 0
				snap.Units[id] = u
			}
		}
		snap.DarkView.RingBearerRegion = ""
		// LightView is irrelevant to Dark — drop it.
		snap.LightView = game.LightSideView{}
	} else {
		// LIGHT side. game.events.unit carries an empty currentRegion for the
		// Ring Bearer (spec §5.2), so on every instance EXCEPT the leader the
		// Ring Bearer's Units[...] entry is blank ("") or frozen at its start
		// region (the instance that handled /game/start applied the un-stripped
		// seed once and then preserves it). The authoritative Light-side value
		// lives in LightView.RingBearerRegion, which every instance keeps
		// current from the Light-only game.ring.position topic. Overlay it so
		// any round-robined instance returns the SAME Ring Bearer position and
		// the marker stops snapping back to start (spec §26: any instance can
		// serve any request).
		if rb := snap.LightView.RingBearerRegion; rb != "" {
			for id, u := range snap.Units {
				if u.Config.Class == "RingBearer" && u.CurrentRegion != rb {
					u.CurrentRegion = rb
					snap.Units[id] = u
				}
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}

// GET /orders/available?unitId=X&playerId=Y
// Returns the set of order types that unit X (commanded by Y) may legally
// issue this turn. Selection is by config fields — no unit-ID branches.
func (h *Handlers) AvailableOrders(w http.ResponseWriter, r *http.Request) {
	unitID := r.URL.Query().Get("unitId")
	playerID := r.URL.Query().Get("playerId")

	cfg, ok := h.Cfg.Units[unitID]
	if !ok {
		http.Error(w, "unknown unit", http.StatusNotFound)
		return
	}

	playerSide := "FREE_PEOPLES"
	if normalizeSide(playerID) == "DARK" {
		playerSide = "SHADOW"
	}
	if cfg.Side != playerSide {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"available": []string{}})
		return
	}

	// DeployNazgul is offered only while the Nazgul sits in its home (start)
	// region — at game start and just after a respawn. Read the live position
	// from the cache to decide.
	atHome := false
	if u, ok := h.Cache.Snapshot().Units[unitID]; ok {
		atHome = u.CurrentRegion == cfg.StartRegion
	}

	available := availableForConfig(cfg, atHome)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"available": available})
}

// availableForConfig drives the available-order list from config fields
// — no unit-id string literals (spec §1, §42, B1). atHome reports whether the
// unit currently sits in its start region (used to gate DeployNazgul).
func availableForConfig(c config.UnitConfig, atHome bool) []string {
	// Every character moves the same way — via routes (spec §5.2: "All units
	// including the Ring Bearer move via the same mechanism: AssignRoute").
	// Movement orders are uniform across all units; the class switch only adds
	// each unit's special actions on top.
	orders := []string{"ASSIGN_ROUTE", "REDIRECT_UNIT"}
	switch c.Class {
	case "RingBearer":
		orders = append(orders, "DESTROY_RING")
	case "Maia":
		// Same MAIA_ABILITY order type for every Maia; config decides the effect
		// (Gandalf OpenPath vs Saruman CorruptPath) in the engine, not here.
		orders = append(orders, "MAIA_ABILITY")
	case "Nazgul":
		// Nazgul also harass paths and fight. DeployNazgul below is their one
		// long-range jump, gated to the home region.
		orders = append(orders, "BLOCK_PATH", "SEARCH_PATH", "ATTACK_REGION")
	default:
		// Hero, FellowshipGuard, GondorArmy, UrukHaiLegion: combat units.
		orders = append(orders, "ATTACK_REGION")
	}
	// FortifyRegion is gated purely on config.canFortify — the spec's
	// "GondorArmy only" lives in config, not in the class switch. GondorArmy's
	// class falls through to default, so without this it could never fortify.
	// Driving it from the config field also keeps any future fortifier working
	// (spec §1, B1 — no unit-ID / class-name branching for capabilities).
	if c.CanFortify {
		orders = append(orders, "FORTIFY_REGION")
	}
	// DeployNazgul is the long-range initial placement, available only from the
	// home region (game start or right after a respawn). Off-home, the Nazgul
	// routes to its target instead, so it can't teleport onto a detected RB.
	if c.Side == "SHADOW" && c.Class == "Nazgul" && atHome {
		orders = append(orders, "DEPLOY_NAZGUL")
	}
	return orders
}

// GET /health
func (h *Handlers) Health(w http.ResponseWriter, r *http.Request) {
	if h.Ready != nil && !h.Ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// seedInitialCache builds a starting WorldStateCache from the loaded
// config. Called by /game/start when no state has been observed yet.
func seedInitialCache(cfg *config.GameConfig) game.WorldStateCache {
	// This is the only place where static config becomes mutable game state.
	// Later turns copy and update this cache instead of reading config again.
	c := game.WorldStateCache{
		Turn:          0,
		TurnStartedAt: time.Now().UnixMilli(),
		Units:         make(map[string]game.UnitSnapshot, len(cfg.Units)),
		Regions:       make(map[string]game.RegionState, len(cfg.Regions)),
		Paths:         make(map[string]game.PathState, len(cfg.Paths)),
		UnitConfigs:   cfg.Units,
	}
	for id, uc := range cfg.Units {
		c.Units[id] = game.UnitSnapshot{
			UnitID:          id,
			Config:          uc,
			CurrentRegion:   uc.StartRegion,
			CurrentStrength: uc.Strength,
			Status:          game.UnitActive,
		}
		if uc.Class == "RingBearer" {
			c.LightView.RingBearerRegion = uc.StartRegion
		}
	}
	for id, rc := range cfg.Regions {
		c.Regions[id] = game.RegionState{
			RegionID:    id,
			Control:     rc.StartControl,
			Terrain:     rc.Terrain,
			SpecialRole: rc.SpecialRole,
			ThreatLevel: rc.StartThreat,
		}
	}
	for id := range cfg.Paths {
		c.Paths[id] = game.PathState{
			PathID: id,
			Status: game.PathOpen,
		}
	}
	return c
}

func nowMillis() int64 { return int64(timeNow()) }
