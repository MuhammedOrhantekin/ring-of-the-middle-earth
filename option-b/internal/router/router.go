package router

import (
	"sync"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/kafka"
)

// Router is the single enforcement point for spec §30 information
// asymmetry — Dark Side never sees ring-bearer.currentRegion.
//
//   - game.ring.position    → Light SSE only
//   - game.ring.detection   → Dark  SSE only
//   - game.broadcast        → Light raw, Dark stripped
//   - game.events.*         → both sides
//   - game.orders.validated → engineCh
//   - game.session          → cacheUpdateCh
type Router struct {
	in            <-chan kafka.RawEvent
	lightSSE      chan<- kafka.RawEvent
	darkSSE       chan<- kafka.RawEvent
	cacheUpd      chan<- kafka.RawEvent
	engine        chan<- kafka.RawEvent
	engineTrigger chan<- struct{}
	engineReset   chan<- struct{}
	unitCfgs      map[string]config.UnitConfig

	wg   sync.WaitGroup
	done chan struct{}
}

// NewRouter wires the channels. Output channels must be buffered enough
// to absorb a burst — the router does not block events for any one
// downstream consumer.
func NewRouter(
	in <-chan kafka.RawEvent,
	lightSSE, darkSSE, cacheUpd, engine chan<- kafka.RawEvent,
	engineTrigger chan<- struct{},
	engineReset chan<- struct{},
	unitCfgs map[string]config.UnitConfig,
) *Router {
	return &Router{
		in:            in,
		lightSSE:      lightSSE,
		darkSSE:       darkSSE,
		cacheUpd:      cacheUpd,
		engine:        engine,
		engineTrigger: engineTrigger,
		engineReset:   engineReset,
		unitCfgs:      unitCfgs,
		done:          make(chan struct{}),
	}
}

// Run starts the single router goroutine.
func (r *Router) Run() {
	r.wg.Add(1)
	go r.loop()
}

// Stop signals the router to exit and waits for the goroutine.
func (r *Router) Stop() {
	close(r.done)
	r.wg.Wait()
}

func (r *Router) loop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.done:
			return
		case ev, ok := <-r.in:
			if !ok {
				return
			}
			r.dispatch(ev)
		}
	}
}

// dispatch implements the spec §30 switch verbatim.
func (r *Router) dispatch(ev kafka.RawEvent) {
	switch ev.Topic {

	case kafka.TopicRingPosition:
		// Light Side only — never darkSSE.
		r.sendSSE(r.lightSSE, ev)
		// Also feed the server-side cache so every instance rebuilds
		// LightView.RingBearerRegion from this Light-only topic (spec §5.2
		// recovery path). cacheUpd is internal state, never exposed to Dark.
		r.sendReliable(r.cacheUpd, ev)

	case kafka.TopicRingDetection:
		// Dark Side only — never lightSSE.
		r.sendSSE(r.darkSSE, ev)
		// Also feed the cache so DarkView.LastDetected stays current on every
		// instance. The Dark intelligence marker can then be restored from
		// /game/state even if the live SSE event was dropped, or a follower
		// (which never saw the leader's in-memory DarkView) served the request.
		// cacheUpd is internal state, never exposed to the Light Side.
		r.sendReliable(r.cacheUpd, ev)

	case kafka.TopicBroadcast:
		// Control message: player-initiated turn advance. Don't forward
		// to SSE — only the engine needs it.
		if t, _ := ev.Value["type"].(string); t == "TurnAdvanceRequest" {
			if r.engineTrigger != nil {
				select {
				case r.engineTrigger <- struct{}{}:
				default:
				}
			}
			return
		} else if t == "SessionReset" {
			r.sendSignal(r.engineReset)
			return
		}
		// GameOver carries a winner: also feed the cache so every instance's
		// /game/state reports game-over even if this SSE event is dropped.
		if _, isGameOver := ev.Value["winner"]; isGameOver {
			r.sendReliable(r.cacheUpd, ev)
		}
		// Both — Dark gets the stripped variant.
		r.sendSSE(r.lightSSE, ev)
		r.sendSSE(r.darkSSE, stripRingBearer(ev, r.unitCfgs))

	case kafka.TopicEventsUnit,
		kafka.TopicEventsRegion,
		kafka.TopicEventsPath:
		// Identical to both. Also fed to the cache updater so this
		// instance's WorldStateCache stays in sync.
		r.sendSSE(r.lightSSE, ev)
		r.sendSSE(r.darkSSE, ev)
		r.sendReliable(r.cacheUpd, ev)

	case kafka.TopicOrdersValidated:
		// Engine work — never SSE. Must not be dropped.
		r.sendReliable(r.engine, ev)

	case kafka.TopicSession:
		// Turn counter updates — cache only. Must not be dropped.
		r.sendReliable(r.cacheUpd, ev)
	}
}

// sendSSE delivers to a player SSE channel without blocking — if a
// consumer falls behind, the event is dropped after the channel buffer
// fills. SSE drops are acceptable per spec (replay via /game/state).
func (r *Router) sendSSE(ch chan<- kafka.RawEvent, ev kafka.RawEvent) {
	if ch == nil {
		return
	}
	select {
	case ch <- ev:
	default:
		// channel full — drop to keep the router responsive.
	}
}

// sendReliable delivers to engine/cache channels. These carry
// authoritative state and validated orders that must NOT be dropped.
// Blocks until the consumer accepts the event or the router shuts down.
func (r *Router) sendReliable(ch chan<- kafka.RawEvent, ev kafka.RawEvent) {
	if ch == nil {
		return
	}
	select {
	case ch <- ev:
	case <-r.done:
		// router shutting down — abandon delivery.
	}
}

func (r *Router) sendSignal(ch chan<- struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	case <-r.done:
	}
}
