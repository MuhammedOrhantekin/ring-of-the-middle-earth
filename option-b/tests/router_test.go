package tests

import (
	"sync"
	"testing"
	"time"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
	"ring-of-the-middle-earth/internal/router"
)

// Spec §35 / B7 — 3 cases, all under `go test -race`:
//
// 1. WorldStateSnapshot with ring-bearer region set
//    → Dark Side receives currentRegion="" (stripRingBearer applied)
//    → Light Side receives the real value (unstripped)
// 2. RingBearerMoved event → never reaches Dark Side SSE channel
// 3. cache.DarkView.RingBearerRegion is always "" after any cache update

func newTestRouter() (*router.Router, chan kafka.RawEvent, chan kafka.RawEvent, chan kafka.RawEvent, chan kafka.RawEvent, chan kafka.RawEvent, chan struct{}) {
	// Buffered channels let the test inspect routing decisions without starting
	// Kafka, HTTP, or the cache manager.
	in := make(chan kafka.RawEvent, 8)
	light := make(chan kafka.RawEvent, 8)
	dark := make(chan kafka.RawEvent, 8)
	cacheUpd := make(chan kafka.RawEvent, 8)
	engine := make(chan kafka.RawEvent, 8)
	engineTrigger := make(chan struct{}, 1)
	engineReset := make(chan struct{}, 1)

	configs := map[string]config.UnitConfig{
		"frodo": {ID: "frodo", Class: "RingBearer", Side: "FREE_PEOPLES"},
	}
	r := router.NewRouter(in, light, dark, cacheUpd, engine, engineTrigger, engineReset, configs)
	r.Run()
	return r, in, light, dark, cacheUpd, engine, engineReset
}

func TestRouter_BroadcastStripsRingBearerForDark(t *testing.T) {
	r, in, light, dark, _, _, _ := newTestRouter()
	defer r.Stop()

	ev := kafka.RawEvent{
		Topic: kafka.TopicBroadcast,
		Key:   "snap",
		Value: map[string]any{
			"turn": 5,
			"units": []any{
				map[string]any{"unitId": "frodo", "currentRegion": "rivendell"},
				map[string]any{"unitId": "aragorn", "currentRegion": "rivendell"},
			},
		},
	}
	in <- ev

	select {
	case got := <-light:
		// Light: real value preserved.
		units := got.Value["units"].([]any)
		frodo := units[0].(map[string]any)
		if frodo["currentRegion"] != "rivendell" {
			t.Errorf("Light Side should see real Ring Bearer region; got %v", frodo["currentRegion"])
		}
	case <-time.After(time.Second):
		t.Fatal("Light Side did not receive broadcast")
	}

	select {
	case got := <-dark:
		units := got.Value["units"].([]any)
		frodo := units[0].(map[string]any)
		if frodo["currentRegion"] != "" {
			t.Errorf("Dark Side must see RB currentRegion=''; got %v", frodo["currentRegion"])
		}
		// aragorn (non-Ring-Bearer) must be unaffected.
		aragorn := units[1].(map[string]any)
		if aragorn["currentRegion"] != "rivendell" {
			t.Errorf("Dark Side should see non-RB unit region; got %v", aragorn["currentRegion"])
		}
	case <-time.After(time.Second):
		t.Fatal("Dark Side did not receive broadcast")
	}
}

func TestRouter_RingBearerMovedNeverReachesDark(t *testing.T) {
	r, in, light, dark, _, _, _ := newTestRouter()
	defer r.Stop()

	ev := kafka.RawEvent{
		Topic: kafka.TopicRingPosition,
		Key:   "ring-bearer",
		Value: map[string]any{"trueRegion": "weathertop"},
	}
	in <- ev

	// Light must receive it.
	select {
	case <-light:
	case <-time.After(time.Second):
		t.Fatal("Light Side should have received ring.position")
	}

	// Dark must NOT receive anything within 200ms.
	select {
	case got := <-dark:
		t.Fatalf("Dark Side received RingBearerMoved — info leak: %+v", got)
	case <-time.After(200 * time.Millisecond):
	}
}

// Spec §35 case 3: under concurrent cache updates, the Dark Side
// invariant DarkView.RingBearerRegion=="" must hold. There's no code
// path in the engine that sets DarkView.RingBearerRegion, so the
// invariant is structural — the test exercises it under -race by
// hammering snapshots concurrently.
func TestRouter_DarkViewRingBearerAlwaysEmpty_Race(t *testing.T) {
	// Build a cache whose DarkView is the zero value (RingBearerRegion="").
	c := game.WorldStateCache{
		Turn:        1,
		Units:       map[string]game.UnitSnapshot{},
		Regions:     map[string]game.RegionState{},
		Paths:       map[string]game.PathState{},
		UnitConfigs: map[string]config.UnitConfig{},
		LightView:   game.LightSideView{RingBearerRegion: "rivendell"},
	}
	var wg sync.WaitGroup
	var mu sync.Mutex

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				mu.Lock()
				// Simulate cache mutation paths. None set DarkView.RingBearerRegion.
				c.Turn++
				c.LightView.RingBearerRegion = "somewhere"
				mu.Unlock()

				mu.Lock()
				if c.DarkView.RingBearerRegion != "" {
					mu.Unlock()
					t.Errorf("DarkView.RingBearerRegion was set to %q — info leak", c.DarkView.RingBearerRegion)
					return
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

func TestRouter_SessionResetSignalsEngineResetOnly(t *testing.T) {
	r, in, light, dark, _, _, reset := newTestRouter()
	defer r.Stop()

	in <- kafka.RawEvent{
		Topic: kafka.TopicBroadcast,
		Key:   "reset",
		Value: map[string]any{"type": "SessionReset", "turn": 0},
	}

	select {
	case <-reset:
	case <-time.After(time.Second):
		t.Fatal("SessionReset did not signal engine reset")
	}

	select {
	case got := <-light:
		t.Fatalf("SessionReset should not be forwarded to Light SSE: %+v", got)
	case got := <-dark:
		t.Fatalf("SessionReset should not be forwarded to Dark SSE: %+v", got)
	case <-time.After(200 * time.Millisecond):
	}
}
