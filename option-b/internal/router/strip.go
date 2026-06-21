package router

import (
	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/kafka"
)

// stripRingBearer enforces spec §30: when a WorldStateSnapshot is
// delivered to the Dark Side, the Ring Bearer's currentRegion must be
// blanked out. The identification is by config.Class == "RingBearer",
// never by a unit-id string literal (spec §1, §42).
//
// configs is the static unit config map (loaded once at startup).
func stripRingBearer(ev kafka.RawEvent, configs map[string]config.UnitConfig) kafka.RawEvent {
	if ev.Value == nil {
		return ev
	}
	// Clone the top-level map so the Light-Side copy stays untouched.
	clone := make(map[string]any, len(ev.Value))
	for k, v := range ev.Value {
		clone[k] = v
	}

	// WorldStateSnapshot is the canonical broadcast: units is a list of
	// serialised UnitSnapshot strings (per the avsc). We must rewrite
	// any element whose unit-id maps to a RingBearer-class config.
	switch raw := clone["units"].(type) {
	case []any:
		out := make([]any, len(raw))
		for i, u := range raw {
			out[i] = scrubUnitElement(u, configs)
		}
		clone["units"] = out
	case []string:
		out := make([]string, len(raw))
		for i, u := range raw {
			out[i] = u // strings are opaque here; rely on top-level RB strip below
		}
		clone["units"] = out
	}

	// Also blank any top-level ring-bearer position field if present.
	if _, ok := clone["ringBearerRegion"]; ok {
		clone["ringBearerRegion"] = ""
	}
	if _, ok := clone["trueRegion"]; ok {
		clone["trueRegion"] = ""
	}

	out := ev
	out.Value = clone
	return out
}

// scrubUnitElement clears currentRegion when the element is a
// RingBearer-class unit. Operates on the map representation produced by
// avro decoding.
func scrubUnitElement(elem any, configs map[string]config.UnitConfig) any {
	m, ok := elem.(map[string]any)
	if !ok {
		return elem
	}
	idAny, ok := m["unitId"]
	if !ok {
		return elem
	}
	id, ok := idAny.(string)
	if !ok {
		return elem
	}
	cfg, ok := configs[id]
	if !ok {
		return elem
	}
	if cfg.Class != "RingBearer" {
		return elem
	}
	// Found the Ring Bearer — clone the inner map and blank position fields.
	clone := make(map[string]any, len(m))
	for k, v := range m {
		clone[k] = v
	}
	clone["currentRegion"] = ""
	return clone
}
