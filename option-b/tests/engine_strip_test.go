package tests

import (
	"sync"
	"testing"
	"time"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/engine"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
)

// Spec §5.2 / §30 / B7: the Ring Bearer's true region must never appear
// on a shared topic. game.events.unit fans out to both sides, so the
// engine must publish the Ring Bearer UnitSnapshot with currentRegion="".

// fakeProducer records every published record so tests can inspect what
// reaches each topic. It satisfies kafka.ProducerAPI without CGo/Kafka.
type fakeProducer struct {
	mu      sync.Mutex
	records []fakeRecord
}

type fakeRecord struct {
	topic  string
	schema string
	key    string
	value  map[string]any
}

func (f *fakeProducer) Produce(topic, key string, value map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, fakeRecord{topic: topic, key: key, value: value})
	return nil
}

func (f *fakeProducer) ProduceAs(topic, schemaName, key string, value map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, fakeRecord{topic: topic, schema: schemaName, key: key, value: value})
	return nil
}

func (f *fakeProducer) WithTransaction(fn func() error) error { return fn() }
func (f *fakeProducer) Flush(time.Duration) int               { return 0 }
func (f *fakeProducer) Close()                                {}

func TestEngine_RingBearerRegionStrippedFromSharedTopic(t *testing.T) {
	cache := game.WorldStateCache{
		Turn: 3,
		Units: map[string]game.UnitSnapshot{
			"frodo": {
				UnitID:        "frodo",
				Config:        config.UnitConfig{ID: "frodo", Class: "RingBearer", Side: "FREE_PEOPLES"},
				CurrentRegion: "rivendell",
				Route:         []string{"rivendell-to-moria"},
				RouteIdx:      0,
				Status:        game.UnitActive,
			},
			"aragorn": {
				UnitID:        "aragorn",
				Config:        config.UnitConfig{ID: "aragorn", Class: "FellowshipGuard", Side: "FREE_PEOPLES"},
				CurrentRegion: "bree",
				Status:        game.UnitActive,
			},
		},
		Regions:     map[string]game.RegionState{},
		Paths:       map[string]game.PathState{},
		UnitConfigs: map[string]config.UnitConfig{},
		LightView:   game.LightSideView{RingBearerRegion: "rivendell"},
	}

	fp := &fakeProducer{}
	if err := engine.PublishWorldState(fp, cache); err != nil {
		t.Fatalf("PublishWorldState: %v", err)
	}

	fp.mu.Lock()
	defer fp.mu.Unlock()
	sawFrodo := false
	for _, r := range fp.records {
		if r.topic != kafka.TopicEventsUnit {
			continue
		}
		if r.key == "frodo" {
			sawFrodo = true
			if got := r.value["currentRegion"]; got != "" {
				t.Errorf("Ring Bearer currentRegion on shared topic must be \"\"; got %q", got)
			}
			if route, ok := r.value["route"].([]any); ok && len(route) != 0 {
				t.Errorf("Ring Bearer route on shared topic must be empty; got %v", route)
			}
		}
		if r.key == "aragorn" {
			if got := r.value["currentRegion"]; got != "bree" {
				t.Errorf("non-Ring-Bearer region must be preserved; got %q", got)
			}
		}
	}
	if !sawFrodo {
		t.Fatal("expected a Ring Bearer UnitSnapshot on game.events.unit")
	}
}

// The Light-only game.ring.position record must reach the cache updater
// channel (for LightView recovery) while still never reaching Dark SSE.
func TestRouter_RingPositionFeedsCacheNotDark(t *testing.T) {
	r, in, light, dark, cacheUpd, _, _ := newTestRouter()
	defer r.Stop()

	in <- kafka.RawEvent{
		Topic: kafka.TopicRingPosition,
		Key:   "FREE_PEOPLES",
		Value: map[string]any{"trueRegion": "weathertop"},
	}

	select {
	case <-light:
	case <-time.After(time.Second):
		t.Fatal("Light SSE should receive ring.position")
	}
	select {
	case got := <-cacheUpd:
		if got.Value["trueRegion"] != "weathertop" {
			t.Errorf("cacheUpd should carry trueRegion; got %v", got.Value["trueRegion"])
		}
	case <-time.After(time.Second):
		t.Fatal("cacheUpd should receive ring.position for LightView recovery")
	}
	select {
	case got := <-dark:
		t.Fatalf("Dark SSE must never receive ring.position: %+v", got)
	case <-time.After(200 * time.Millisecond):
	}
}
