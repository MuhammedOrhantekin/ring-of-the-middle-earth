package engine

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"ring-of-the-middle-earth/internal/cache"
	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
)

// Engine is the TurnProcessor goroutine (spec §28).
//
// It accumulates validated orders arriving on validatedCh until tickCh
// fires (every 60 s per spec §31), then runs game.ProcessTurn against
// the current cache snapshot. The resulting events are published to
// Kafka and the new cache state is sent to the CacheManager.
type Engine struct {
	cfg     *config.GameConfig
	graph   *game.Graph
	cache   *cache.Manager
	prod    kafka.ProducerAPI // idempotent producer for ordinary events
	txnProd kafka.ProducerAPI // transactional producer for snapshots / GameOver

	validatedCh <-chan kafka.RawEvent
	tickCh      <-chan time.Time
	triggerCh   <-chan struct{} // manual "end turn" trigger from HTTP
	resetCh     <-chan struct{} // game/session reset signal from broadcast
	isLeader    func() bool     // true if this instance owns partition 0 of orders.validated

	pendingMu sync.Mutex
	pending   []game.Order

	wg   sync.WaitGroup
	done chan struct{}
}

// New constructs the engine.
//
// isLeader is consulted on every tick — only the leader instance runs
// ProcessTurn. With nil, every instance ticks (single-node mode).
func New(
	cfg *config.GameConfig,
	graph *game.Graph,
	cm *cache.Manager,
	prod, txnProd kafka.ProducerAPI,
	validatedCh <-chan kafka.RawEvent,
	tickCh <-chan time.Time,
	triggerCh <-chan struct{},
	resetCh <-chan struct{},
	isLeader func() bool,
) *Engine {
	if isLeader == nil {
		isLeader = func() bool { return true }
	}
	return &Engine{
		cfg:         cfg,
		graph:       graph,
		cache:       cm,
		prod:        prod,
		txnProd:     txnProd,
		validatedCh: validatedCh,
		tickCh:      tickCh,
		triggerCh:   triggerCh,
		resetCh:     resetCh,
		isLeader:    isLeader,
		done:        make(chan struct{}),
	}
}

// Run starts the engine goroutine. Returns immediately.
func (e *Engine) Run() {
	e.wg.Add(1)
	go e.loop()
}

// Stop signals the engine to exit and waits for the goroutine.
func (e *Engine) Stop() {
	close(e.done)
	e.wg.Wait()
}

func (e *Engine) loop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.done:
			return
		case ev, ok := <-e.validatedCh:
			if !ok {
				return
			}
			e.handleValidatedOrder(ev)
		case <-e.tickCh:
			// Only the partition-0 leader advances turns. Other instances
			// keep accumulating validated orders in their pending list and
			// catch up via game.session / WorldStateSnapshot once the
			// leader publishes the next turn.
			if !e.isLeader() {
				continue
			}
			e.advanceTurn()
		case <-e.triggerCh:
			// Player-initiated "end turn". Same leader gating as ticks.
			if !e.isLeader() {
				continue
			}
			log.Printf("engine: manual turn advance requested")
			e.advanceTurn()
		case <-e.resetCh:
			e.clearPending()
			log.Printf("engine: pending orders cleared after session reset")
		}
	}
}

func (e *Engine) clearPending() {
	e.pendingMu.Lock()
	e.pending = nil
	e.pendingMu.Unlock()
}

// handleValidatedOrder parses an OrderValidated record into a game.Order
// and appends it to the pending list for the current turn.
func (e *Engine) handleValidatedOrder(ev kafka.RawEvent) {
	playerID, _ := ev.Value["playerId"].(string)
	unitID, _ := ev.Value["unitId"].(string)
	orderType, _ := ev.Value["orderType"].(string)
	turn, _ := toInt(ev.Value["turn"])

	// Payload is bytes containing a JSON object whose fields depend on
	// the order type — see Part 2 PayloadParser convention.
	var payload struct {
		PathIDs      []string `json:"pathIds"`
		NewPathIDs   []string `json:"newPathIds"`
		PathID       string   `json:"pathId"`
		TargetPathID string   `json:"targetPathId"`
		TargetRegion string   `json:"targetRegion"`
	}
	if raw, ok := ev.Value["payload"].([]byte); ok && len(raw) > 0 {
		if err := json.Unmarshal(raw, &payload); err != nil {
			log.Printf("engine: malformed payload: %v", err)
		}
	}

	order := game.Order{
		OrderType:    game.OrderType(orderType),
		PlayerID:     playerID,
		UnitID:       unitID,
		Turn:         turn,
		PathIDs:      payload.PathIDs,
		NewPathIDs:   payload.NewPathIDs,
		PathID:       payload.PathID,
		TargetPathID: payload.TargetPathID,
		TargetRegion: payload.TargetRegion,
	}
	e.pendingMu.Lock()
	defer e.pendingMu.Unlock()
	// Dedup: each order may arrive twice (shared rotr-engine group and
	// per-instance rotr-engine-orders-<id> group both consume it).
	for _, p := range e.pending {
		if p.UnitID == order.UnitID && p.Turn == order.Turn && p.OrderType == order.OrderType {
			return
		}
	}
	e.pending = append(e.pending, order)
}

// advanceTurn executes the 13-step turn pipeline against the current
// cache snapshot, publishes resulting events, updates the cache, and
// handles GameOver via a Kafka transaction.
func (e *Engine) advanceTurn() {
	// Work on a snapshot so the turn calculation has a stable view even while
	// cache patches from Kafka keep arriving on follower instances.
	current := e.cache.Snapshot()

	// game.events.unit carries an empty currentRegion for the Ring Bearer
	// (spec §5.2), so a follower-turned-leader rebuilds the Ring Bearer unit
	// with a blank region. Restore it from LightView.RingBearerRegion (kept
	// current from the Light-only game.ring.position topic) before the turn
	// runs so movement, detection, and win checks see the true position.
	if rb := current.LightView.RingBearerRegion; rb != "" {
		for id, u := range current.Units {
			if u.Config.Class == "RingBearer" && u.CurrentRegion == "" {
				u.CurrentRegion = rb
				current.Units[id] = u
			}
		}
	}

	e.pendingMu.Lock()
	rawOrders := e.pending
	e.pending = nil
	e.pendingMu.Unlock()

	// Drop only badly stale orders — more than 1 turn behind. Allow ±1
	// turn jitter so the boundary race (order submitted just before a
	// tick) doesn't silently lose otherwise-valid orders. Topology 1 is
	// the authoritative WRONG_TURN gate per spec §5.1.
	orders := make([]game.Order, 0, len(rawOrders))
	for _, o := range rawOrders {
		if o.Turn < current.Turn-1 {
			log.Printf("engine: dropping stale order unit=%s type=%s order.turn=%d current.turn=%d",
				o.UnitID, o.OrderType, o.Turn, current.Turn)
			continue
		}
		orders = append(orders, o)
	}

	input := game.TurnInput{Turn: current.Turn + 1, Orders: orders}

	// Debug snapshot: which units are at the Ring Bearer's region this turn?
	rbRegion := current.LightView.RingBearerRegion
	if rbRegion != "" {
		var sameRegion []string
		for id, u := range current.Units {
			if u.CurrentRegion == rbRegion && u.Status == game.UnitActive {
				sameRegion = append(sameRegion, id+"("+u.Config.Class+")")
			}
		}
		log.Printf("engine: pre-turn %d rb=%s same-region=%v hiddenUntil=%d",
			input.Turn, rbRegion, sameRegion, e.cfg.HiddenUntilTurn)
	}
	// Log all orders applied this turn — diagnoses missing/rejected orders.
	for _, o := range orders {
		log.Printf("engine: applying order unit=%s type=%s turn=%d paths=%v target=%s",
			o.UnitID, o.OrderType, o.Turn, append(o.PathIDs, o.NewPathIDs...), o.TargetRegion)
	}
	// Log current routes — verifies AssignRoute persisted.
	for id, u := range current.Units {
		if len(u.Route) > 0 {
			log.Printf("engine: route state unit=%s at=%s route=%v idx=%d traversal=%d",
				id, u.CurrentRegion, u.Route, u.RouteIdx, u.TraversalTurnsLeft)
		}
	}

	out := game.ProcessTurn(input, current, e.graph, e.cfg.HiddenUntilTurn, e.cfg.MaxTurns)
	out.Cache.Turn = input.Turn
	// Anchor the UI countdown to the moment this turn began on the leader.
	// Followers learn the same value via the game.session record.
	out.Cache.TurnStartedAt = time.Now().UnixMilli()

	// Per-event publish — UnitMoved / PathStatusChanged / etc.
	if err := PublishTurnEvents(e.prod, out.Events); err != nil {
		log.Printf("engine: publish turn events: %v", err)
	}
	// Authoritative snapshot for KTable hydration.
	if err := PublishWorldState(e.txnProd, out.Cache); err != nil {
		log.Printf("engine: publish world state: %v", err)
	}
	// Replace the local cache.
	e.cache.Apply(out.Cache)

	// GameOver — exactly-once via transactional producer (spec §13, K6).
	if out.GameOver != nil {
		if err := EmitGameOver(e.txnProd, *out.GameOver); err != nil {
			log.Printf("engine: emit GameOver: %v", err)
		}
	}
}

func toInt(v any) (int, bool) {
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
