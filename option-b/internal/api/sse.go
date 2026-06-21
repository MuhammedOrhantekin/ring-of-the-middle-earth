package api

import (
	"encoding/json"
	"net/http"
	"sync"

	"ring-of-the-middle-earth/internal/kafka"
)

// SSEBroker fans router events out to connected HTTP clients.
//
// The router writes per-side raw events into LightInput and DarkInput;
// the broker tracks open connections and forwards events to each one.
// On disconnect the per-connection goroutine returns and the broker
// drops the subscription — no leaks (spec §31 / B9).
type SSEBroker struct {
	LightInput <-chan kafka.RawEvent
	DarkInput  <-chan kafka.RawEvent

	mu        sync.Mutex
	lightSubs map[chan kafka.RawEvent]struct{}
	darkSubs  map[chan kafka.RawEvent]struct{}

	done chan struct{}
	wg   sync.WaitGroup
}

func NewSSEBroker(light, dark <-chan kafka.RawEvent) *SSEBroker {
	// Each side has its own subscriber set so the router can enforce
	// information asymmetry before the event reaches browser clients.
	return &SSEBroker{
		LightInput: light,
		DarkInput:  dark,
		lightSubs:  make(map[chan kafka.RawEvent]struct{}),
		darkSubs:   make(map[chan kafka.RawEvent]struct{}),
		done:       make(chan struct{}),
	}
}

// Run starts the two fan-out goroutines.
func (b *SSEBroker) Run() {
	b.wg.Add(2)
	go b.fanOut(b.LightInput, &b.lightSubs)
	go b.fanOut(b.DarkInput, &b.darkSubs)
}

// Stop signals the broker to exit; per-connection goroutines exit when
// the request context is cancelled.
func (b *SSEBroker) Stop() {
	close(b.done)
	b.wg.Wait()
}

func (b *SSEBroker) fanOut(in <-chan kafka.RawEvent, subs *map[chan kafka.RawEvent]struct{}) {
	defer b.wg.Done()
	for {
		select {
		case <-b.done:
			return
		case ev, ok := <-in:
			if !ok {
				return
			}
			b.mu.Lock()
			// Every subscriber gets the same event value. Slow browser tabs do
			// not block the game; their channel is allowed to drop updates.
			for sub := range *subs {
				select {
				case sub <- ev:
				default: // slow client: drop
				}
			}
			b.mu.Unlock()
		}
	}
}

func (b *SSEBroker) subscribe(side string) (chan kafka.RawEvent, func()) {
	// One buffered channel per HTTP connection keeps slow clients isolated
	// from each other and from the router. Sized to hold a full turn-end burst
	// (~72 snapshot events + WorldStateSnapshot + GameOver) so climactic
	// one-off events like GameOver are not dropped mid-burst.
	ch := make(chan kafka.RawEvent, 512)
	b.mu.Lock()
	if side == "DARK" {
		b.darkSubs[ch] = struct{}{}
	} else {
		b.lightSubs[ch] = struct{}{}
	}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		if side == "DARK" {
			delete(b.darkSubs, ch)
		} else {
			delete(b.lightSubs, ch)
		}
		b.mu.Unlock()
		close(ch)
	}
}

// HandleEvents serves /events as Server-Sent Events.
// Query parameter playerId selects the side (LIGHT|DARK).
func (b *SSEBroker) HandleEvents(w http.ResponseWriter, r *http.Request) {
	side := normalizeSide(r.URL.Query().Get("playerId"))
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch, unsub := b.subscribe(side)
	defer unsub()

	enc := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			payload := map[string]any{
				"topic": ev.Topic,
				"key":   ev.Key,
				"value": ev.Value,
			}
			if _, err := w.Write([]byte("data: ")); err != nil {
				return
			}
			if err := enc.Encode(payload); err != nil {
				return
			}
			if _, err := w.Write([]byte("\n")); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func normalizeSide(s string) string {
	// The UI uses LIGHT/DARK while some payloads use FREE_PEOPLES/SHADOW.
	// Handlers normalize to the two browser-facing sides.
	if s == "DARK" || s == "SHADOW" {
		return "DARK"
	}
	return "LIGHT"
}
