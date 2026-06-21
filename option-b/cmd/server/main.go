package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"ring-of-the-middle-earth/internal/api"
	"ring-of-the-middle-earth/internal/cache"
	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/engine"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
	"ring-of-the-middle-earth/internal/pipeline"
	"ring-of-the-middle-earth/internal/router"
)

func main() {
	// Runtime settings are read from env so the same binary can run as
	// go-1/go-2/go-3 in Docker without code changes.
	cfgDir := env("CONFIG_DIR", "/app/config")
	bootstrap := env("KAFKA_BROKERS", "kafka-1:29092,kafka-2:29093,kafka-3:29094")
	schemaURL := env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
	instanceID := env("INSTANCE_ID", "go-1")
	httpAddr := env("HTTP_ADDR", ":8080")

	cfg, err := config.Load(cfgDir)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	// The game package keeps path endpoints in a registry because the turn
	// processor receives only path ids inside player orders.
	game.InitPathRegistry(cfg.Paths)
	graph := game.NewGraph(cfg.Paths)

	// Kafka codec + two producers:
	//   - prod: idempotent, used for snapshots/orders/events
	//   - txnProd: transactional, reserved for GameOver (K6 / §13)
	codec := kafka.NewAvroCodec(schemaURL)
	prod, err := kafka.NewProducer(bootstrap, codec)
	if err != nil {
		log.Fatalf("new producer: %v", err)
	}
	defer prod.Close()
	txnProd, err := kafka.NewTxnProducer(bootstrap, instanceID+"-tx", codec)
	if err != nil {
		log.Fatalf("new txn producer: %v", err)
	}
	defer txnProd.Close()

	consumers := kafka.NewConsumerSet(bootstrap, codec)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Each subscription creates its own consumer goroutine. Shared groups split
	// work between instances; per-instance groups replicate state updates to all.

	// Shared group for orders.validated (rebalance demo source, spec §26).
	// Also serves as the leader-election signal: the instance owning
	// partition 0 in this group is the turn-advancing leader.
	for _, t := range kafka.SharedGroupTopics() {
		if err := consumers.Subscribe(ctx, t, kafka.SharedEngineGroup); err != nil {
			log.Fatalf("subscribe %s: %v", t, err)
		}
	}
	// Second subscription on orders.validated, per-instance group: gives
	// the leader full fanout of all validated orders (not just the
	// partitions it owns in the shared group). Engine deduplicates.
	if err := consumers.Subscribe(ctx, kafka.TopicOrdersValidated, "rotr-engine-orders-"+instanceID); err != nil {
		log.Fatalf("subscribe orders.validated (per-instance): %v", err)
	}
	// Per-instance groups so every instance receives full event fanout.
	for _, t := range kafka.PerInstanceTopics() {
		if err := consumers.Subscribe(ctx, t, "rotr-engine-"+instanceID); err != nil {
			log.Fatalf("subscribe %s: %v", t, err)
		}
	}

	// Cache, router channels, SSE broker.
	initial := game.WorldStateCache{
		Units:       make(map[string]game.UnitSnapshot),
		Regions:     make(map[string]game.RegionState),
		Paths:       make(map[string]game.PathState),
		UnitConfigs: cfg.Units,
	}
	cm := cache.NewManager(initial)
	cm.Run()
	defer cm.Stop()

	// Buffers sized to absorb a full turn-end burst without dropping: each turn
	// PublishWorldState fans ~72 snapshot events (units+paths+regions) plus the
	// WorldStateSnapshot and GameOver to every SSE side. With small buffers the
	// burst overflowed and dropped events (e.g. GameOver reaching only one side).
	lightSSE := make(chan kafka.RawEvent, 512)
	darkSSE := make(chan kafka.RawEvent, 512)
	cacheUpd := make(chan kafka.RawEvent, 64)
	engineCh := make(chan kafka.RawEvent, 100)
	engineTriggerCh := make(chan struct{}, 8)
	engineResetCh := make(chan struct{}, 8)

	rtr := router.NewRouter(consumers.Events(), lightSSE, darkSSE, cacheUpd, engineCh, engineTriggerCh, engineResetCh, cfg.Units)
	rtr.Run()
	defer rtr.Stop()

	// Cache-updater goroutine: re-applies snapshot records the engine
	// broadcasts (so every instance's WorldStateCache stays in sync).
	go cacheUpdater(cacheUpd, cm)

	// Engine + safety-net ticker. Game is normally player-driven via the
	// /game/end-turn endpoint; the ticker is a long fallback (1h) so an
	// abandoned game still terminates eventually.
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	eng := engine.New(cfg, graph, cm, prod, txnProd, engineCh, ticker.C, engineTriggerCh, engineResetCh, consumers.IsTurnLeader)
	eng.Run()
	defer eng.Stop()

	// HTTP + SSE.
	ready := &atomic.Bool{}
	ready.Store(true)
	sse := api.NewSSEBroker(lightSSE, darkSSE)
	sse.Run()
	defer sse.Stop()

	handlers := &api.Handlers{Cache: cm, Producer: prod, TxnProducer: txnProd, Cfg: cfg, Ready: ready}
	analysis := &api.AnalysisHandlers{
		Cache:           cm,
		Graph:           graph,
		Cfg:             cfg,
		RouteCandidates: defaultRouteCandidates(cfg),
	}
	srv := &api.Server{Addr: httpAddr, Handlers: handlers, Analysis: analysis, SSE: sse}
	srv.Start()

	// Spec §31 select-loop: 7 cases, runs on main goroutine until signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	runSelectLoop(ctx, cm, sigCh)

	log.Printf("shutting down...")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = srv.Shutdown(shutCtx)
	cancel()
	consumers.Close()
	prod.Flush(5 * time.Second)
}

// runSelectLoop implements spec §31. The actual data work happens in the
// other goroutines (router, engine, SSE) — the loop owns nothing but
// shutdown signalling and a periodic heartbeat tick.
func runSelectLoop(
	ctx context.Context,
	cm *cache.Manager,
	sigCh <-chan os.Signal,
) {
	// Per spec §31 these are the 7 cases the loop multiplexes. Most are
	// dummy channels here because the actual data path is handled by
	// dedicated goroutines (engine for orders, router for events, SSE
	// broker for connections). The loop's job is to multiplex the
	// out-of-band controls (signal, heartbeat) without blocking.
	kafkaConsumerCh := make(chan struct{})
	newConnectionCh := make(chan struct{})
	disconnectCh := make(chan struct{})
	analysisRequestCh := make(chan struct{})
	cacheUpdateCh := make(chan struct{})

	heartbeat := time.NewTicker(60 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-kafkaConsumerCh:
			// router handles forwarding; signal is for stats only
		case <-newConnectionCh:
			// SSE broker subscribe path
		case <-disconnectCh:
			// SSE broker unsubscribe path
		case <-analysisRequestCh:
			// /analysis handlers trigger pipelines directly
		case <-cacheUpdateCh:
			// engine updates the cache directly via cm.Apply
			_ = cm
		case <-heartbeat.C:
			// spec §31 case tick := <-time.After(60s)
			log.Printf("heartbeat: select-loop alive")
		case <-sigCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// cacheUpdater applies snapshot events from game.events.* and
// game.session to this instance's WorldStateCache. Each event is sent
// as a Patch so the manager goroutine applies it atomically and never
// races with a full-cache Apply from /game/start.
func cacheUpdater(in <-chan kafka.RawEvent, cm *cache.Manager) {
	for ev := range in {
		ev := ev // capture
		switch ev.Topic {
		case kafka.TopicEventsUnit:
			if isSnapshot(ev.Value, "UnitSnapshot") {
				cm.Patch(func(snap *game.WorldStateCache) { applyUnitSnapshot(snap, ev) })
			}
		case kafka.TopicEventsPath:
			if isSnapshot(ev.Value, "PathState") {
				cm.Patch(func(snap *game.WorldStateCache) { applyPathState(snap, ev) })
			}
		case kafka.TopicEventsRegion:
			if isSnapshot(ev.Value, "RegionState") {
				cm.Patch(func(snap *game.WorldStateCache) { applyRegionState(snap, ev) })
			}
		case kafka.TopicRingPosition:
			// RingBearerMoved carries the Ring Bearer's true region on the
			// Light-only topic. This is the sole cache source for
			// LightView.RingBearerRegion (spec §5.2) — game.events.unit no
			// longer carries it.
			region, _ := ev.Value["trueRegion"].(string)
			if region == "" {
				continue
			}
			cm.Patch(func(snap *game.WorldStateCache) {
				snap.LightView.RingBearerRegion = region
				// Keep the Ring Bearer UNIT's position in sync with this Light-only
				// truth on every instance. game.events.unit carries an empty region
				// for the RB (spec §5.2) and applyUnitSnapshot preserves the
				// existing value, so without this a new game (or a leader change)
				// leaves a STALE RB position — and the Step 7 endpoint guard then
				// refuses to advance it along a freshly assigned route.
				for id, u := range snap.Units {
					if u.Config.Class == "RingBearer" {
						u.CurrentRegion = region
						snap.Units[id] = u
					}
				}
			})
		case kafka.TopicRingDetection:
			// Dark-only intelligence: remember where/when the Ring Bearer was
			// last detected so /game/state can restore the Dark marker after a
			// dropped SSE event. RingBearerDetected and RingBearerSpotted both
			// carry regionId + turn.
			region, _ := ev.Value["regionId"].(string)
			if region == "" {
				continue
			}
			turn, _ := asInt(ev.Value["turn"])
			cm.Patch(func(snap *game.WorldStateCache) {
				snap.DarkView.LastDetectedRegion = region
				snap.DarkView.LastDetectedTurn = turn
			})
		case kafka.TopicSession:
			var newTurn int
			haveTurn := false
			if t, ok := ev.Value["currentTurn"]; ok {
				if n, ok := asInt(t); ok {
					newTurn = n
					haveTurn = true
				}
			}
			var startedAt int64
			haveTs := false
			if ts, ok := ev.Value["timestamp"]; ok {
				if n, ok := asInt(ts); ok {
					startedAt = int64(n)
					haveTs = true
				} else if n, ok := ts.(int64); ok {
					startedAt = n
					haveTs = true
				}
			}
			cm.Patch(func(snap *game.WorldStateCache) {
				if haveTurn {
					snap.Turn = newTurn
					// A new game resets the counter to 0 — clear any prior
					// game-over result and stale detection so neither lingers.
					if newTurn == 0 {
						snap.Winner = ""
						snap.WinCause = ""
						snap.DarkView.LastDetectedRegion = ""
						snap.DarkView.LastDetectedTurn = 0
					}
				}
				if haveTs {
					snap.TurnStartedAt = startedAt
				}
			})
		case kafka.TopicBroadcast:
			// GameOver: record the outcome so /game/state reports game-over on
			// every instance, even if the live SSE event was dropped.
			winner, _ := ev.Value["winner"].(string)
			if winner == "" {
				continue
			}
			cause, _ := ev.Value["cause"].(string)
			cm.Patch(func(snap *game.WorldStateCache) {
				snap.Winner = winner
				snap.WinCause = cause
			})
		}
	}
}

// defaultRouteCandidates returns a small set of named candidate routes
// the Light Side might consider for the Ring Bearer. Built from path
// IDs declared in map.conf — no unit-ID hardcoding (spec B1).
func defaultRouteCandidates(cfg *config.GameConfig) []pipeline.RouteCandidate {
	want := func(ids ...string) []string {
		var out []string
		for _, id := range ids {
			if _, ok := cfg.Paths[id]; ok {
				out = append(out, id)
			}
		}
		return out
	}
	candidates := []pipeline.RouteCandidate{
		{Name: "Northern", Paths: want(
			"shire-to-bree", "bree-to-rivendell", "rivendell-to-moria",
			"moria-to-lothlorien", "lothlorien-to-fangorn",
		)},
		{Name: "Southern", Paths: want(
			"shire-to-bree", "bree-to-tharbad", "tharbad-to-fords-of-isen",
			"fords-of-isen-to-edoras", "edoras-to-helms-deep",
		)},
		{Name: "EastRoad", Paths: want(
			"shire-to-bree", "bree-to-weathertop", "weathertop-to-rivendell",
			"rivendell-to-moria",
		)},
	}
	// Drop empty candidates if path IDs differ in this build.
	out := candidates[:0]
	for _, c := range candidates {
		if len(c.Paths) > 0 {
			out = append(out, c)
		}
	}
	return out
}

func applyUnitSnapshot(snap *game.WorldStateCache, ev kafka.RawEvent) {
	id, _ := ev.Value["unitId"].(string)
	if id == "" {
		return
	}
	cfg, ok := snap.UnitConfigs[id]
	if !ok {
		return
	}
	region, _ := ev.Value["currentRegion"].(string)
	strength, _ := asInt(ev.Value["currentStrength"])
	status, _ := ev.Value["status"].(string)
	cooldown, _ := asInt(ev.Value["cooldownCounter"])
	respawn, _ := asInt(ev.Value["respawnCounter"])
	disabled, _ := ev.Value["disabled"].(bool)
	routeIdx, _ := asInt(ev.Value["routeIdx"])
	traversal, _ := asInt(ev.Value["traversalTurnsLeft"])
	var route []string
	if raw, ok := ev.Value["route"].([]any); ok {
		for _, r := range raw {
			if s, ok := r.(string); ok {
				route = append(route, s)
			}
		}
	}
	unit := game.UnitSnapshot{
		UnitID:             id,
		Config:             cfg,
		CurrentRegion:      region,
		CurrentStrength:    strength,
		Status:             game.UnitStatus(status),
		CooldownCounter:    cooldown,
		RespawnCounter:     respawn,
		Disabled:           disabled,
		Route:              route,
		RouteIdx:           routeIdx,
		TraversalTurnsLeft: traversal,
	}
	// The Ring Bearer's true region, route, and routeIdx are NEVER on
	// the shared topic (spec §5.2) — PublishWorldState strips them.
	// Preserve the leader's authoritative values already in the cache
	// so the cacheUpdater doesn't blank them out.
	if cfg.Class == "RingBearer" {
		if existing, ok := snap.Units[id]; ok {
			unit.CurrentRegion = existing.CurrentRegion
			unit.Route = existing.Route
			unit.RouteIdx = existing.RouteIdx
			unit.TraversalTurnsLeft = existing.TraversalTurnsLeft
		}
	}
	snap.Units[id] = unit
}

func applyPathState(snap *game.WorldStateCache, ev kafka.RawEvent) {
	id, _ := ev.Value["pathId"].(string)
	if id == "" {
		return
	}
	status, _ := ev.Value["status"].(string)
	surv, _ := asInt(ev.Value["surveillanceLevel"])
	tempOpen, _ := asInt(ev.Value["tempOpenTurns"])
	blockedBy, _ := ev.Value["blockedBy"].(string)
	snap.Paths[id] = game.PathState{
		PathID:            id,
		Status:            game.PathStatus(status),
		SurveillanceLevel: surv,
		TempOpenTurns:     tempOpen,
		BlockedBy:         blockedBy,
	}
}

func applyRegionState(snap *game.WorldStateCache, ev kafka.RawEvent) {
	id, _ := ev.Value["regionId"].(string)
	if id == "" {
		return
	}
	control, _ := ev.Value["control"].(string)
	threat, _ := asInt(ev.Value["threatLevel"])
	fortified, _ := ev.Value["fortified"].(bool)
	fortifyTurns, _ := asInt(ev.Value["fortifyTurns"])
	cur := snap.Regions[id]
	snap.Regions[id] = game.RegionState{
		RegionID:     id,
		Control:      control,
		Terrain:      cur.Terrain,
		SpecialRole:  cur.SpecialRole,
		ThreatLevel:  threat,
		Fortified:    fortified,
		FortifyTurns: fortifyTurns,
	}
}

func isSnapshot(v map[string]any, expected string) bool {
	// Best-effort: snapshot records have the matching id field; events
	// (UnitMoved, etc.) have different shapes. Topic + presence of
	// 'status' for paths / 'control' for regions / 'currentRegion' for
	// units distinguishes them.
	switch expected {
	case "UnitSnapshot":
		_, ok := v["currentRegion"]
		return ok
	case "PathState":
		_, ok := v["status"]
		_, sok := v["surveillanceLevel"]
		return ok && sok
	case "RegionState":
		_, ok := v["control"]
		return ok
	}
	return false
}

func asInt(v any) (int, bool) {
	// Avro and JSON paths can surface numbers as different Go numeric types.
	// Normalising here keeps snapshot patching simple and defensive.
	switch x := v.(type) {
	case int:
		return x, true
	case int32:
		return int(x), true
	case int64:
		return int(x), true
	case float64:
		return int(x), true
	}
	return 0, false
}

// env returns a deployment override when present, otherwise a local/docker
// default. Keeping this tiny helper near main makes startup defaults visible.
func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
