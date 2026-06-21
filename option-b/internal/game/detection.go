package game

import "log"

// DetectionResult carries the outcome of the per-turn detection check (Section 3.6).
type DetectionResult struct {
	Exposed        bool
	DetectedRegion string // trueRegion of Ring Bearer when at least one Nazgul detects it
}

// RunDetection executes the detection formula from Section 3.6.
//
// Suppressed when turn <= hiddenUntilTurn (Section 1.3).
//
// Sauron passive — Eye of Sauron:
//
//	While any unit with class=Maia, side=SHADOW, indestructible=true is in
//	"mordor" and ACTIVE, all Nazgul gain +1 effective detection range.
//	Identified purely by config fields — no ID string literals.
//
// For each Nazgul (class="Nazgul") that is ACTIVE:
//
//	range = config.DetectionRange [+ 1 if Sauron passive active]
//	if graph.Distance(nazgul.region, ringBearer.trueRegion) <= range → exposed = true
func RunDetection(
	cache WorldStateCache,
	graph *Graph,
	turn int,
	hiddenUntilTurn int,
) DetectionResult {
	var result DetectionResult

	if turn <= hiddenUntilTurn {
		log.Printf("detection: turn=%d suppressed (hiddenUntil=%d)", turn, hiddenUntilTurn)
		return result
	}

	rbRegion := cache.LightView.RingBearerRegion
	if rbRegion == "" {
		log.Printf("detection: turn=%d skipped — LightView.RingBearerRegion empty", turn)
		return result
	}

	// Sauron passive: class=Maia AND side=SHADOW AND indestructible=true
	// AND currentRegion==config.StartRegion AND status=ACTIVE.
	// StartRegion is used instead of a hardcoded "mordor" string — no region ID literal.
	sauronActive := false
	for _, u := range cache.Units {
		if u.Config.Class == "Maia" &&
			u.Config.Side == "SHADOW" &&
			u.Config.Indestructible &&
			u.CurrentRegion == u.Config.StartRegion &&
			u.Status == UnitActive {
			sauronActive = true
			break
		}
	}

	// Detection formula per Nazgul (Section 3.6).
	for id, u := range cache.Units {
		if u.Config.Class != "Nazgul" || u.Status != UnitActive {
			continue
		}
		effectiveRange := u.Config.DetectionRange
		if sauronActive {
			effectiveRange++
		}
		dist := graph.Distance(u.CurrentRegion, rbRegion)
		log.Printf("detection: turn=%d nazgul=%s at=%s rb=%s dist=%d range=%d sauron=%v",
			turn, id, u.CurrentRegion, rbRegion, dist, effectiveRange, sauronActive)
		if dist >= 0 && dist <= effectiveRange {
			result.Exposed = true
			result.DetectedRegion = rbRegion
			// Emit once; turn processor emits RingBearerDetected per detection.
		}
	}

	return result
}

// CheckSurveillanceExposure returns true when the Ring Bearer crossed a path
// with surveillanceLevel >= 1 this turn (Section 6 Step 7).
// Suppressed on turns 1..hiddenUntilTurn (Section 1.3).
func CheckSurveillanceExposure(path PathState, turn int, hiddenUntilTurn int) bool {
	return turn > hiddenUntilTurn && path.SurveillanceLevel >= 1
}
