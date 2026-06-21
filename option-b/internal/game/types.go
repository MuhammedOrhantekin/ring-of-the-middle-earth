package game

import "ring-of-the-middle-earth/internal/config"

// PathStatus mirrors the spec-defined path states.
type PathStatus string

const (
	PathOpen            PathStatus = "OPEN"
	PathThreatened      PathStatus = "THREATENED"
	PathBlocked         PathStatus = "BLOCKED"
	PathTemporarilyOpen PathStatus = "TEMPORARILY_OPEN"
)

// UnitStatus represents the lifecycle state of a unit.
type UnitStatus string

const (
	UnitActive     UnitStatus = "ACTIVE"
	UnitDestroyed  UnitStatus = "DESTROYED"
	UnitRespawning UnitStatus = "RESPAWNING"
)

// RegionState is the mutable runtime state of a region.
type RegionState struct {
	RegionID    string
	Control     string // FREE_PEOPLES | SHADOW | NEUTRAL
	Terrain     string // PLAINS | MOUNTAINS | FOREST | FORTRESS | VOLCANIC | SWAMP
	SpecialRole string // RING_BEARER_START | RING_DESTRUCTION_SITE | SHADOW_STRONGHOLD | NONE
	// Threat/Fortified are mutable tactical values used by combat and route
	// risk scoring; the static region identity remains in config.RegionConfig.
	ThreatLevel  int
	Fortified    bool
	FortifyTurns int
}

// PathState is the mutable runtime state of a path.
type PathState struct {
	PathID            string
	Status            PathStatus
	SurveillanceLevel int
	TempOpenTurns     int
	BlockedBy         string // unitId of the blocking unit, "" if none
}

// UnitSnapshot is the mutable runtime state of a unit.
// UnitID mirrors Config.ID for convenient map lookups without repeating the string.
type UnitSnapshot struct {
	UnitID             string
	Config             config.UnitConfig // read-only
	CurrentRegion      string
	CurrentStrength    int
	Status             UnitStatus
	RespawnCounter     int
	CooldownCounter    int
	Disabled           bool     // true when a Maia's home region falls to the enemy side
	Route              []string // ordered pathIds
	RouteIdx           int
	TraversalTurnsLeft int // turns remaining on the current path segment (path.cost countdown)
}

// LightSideView carries Ring Bearer info visible only to the Light Side.
type LightSideView struct {
	RingBearerRegion string
	AssignedRoute    []string
	RouteIdx         int
}

// DarkSideView carries the Dark Side's knowledge of the Ring Bearer.
// RingBearerRegion is ALWAYS "". No code path ever sets it.
type DarkSideView struct {
	RingBearerRegion   string // always ""
	LastDetectedRegion string
	LastDetectedTurn   int
}

// WorldStateCache is owned by the CacheManager goroutine.
// Workers always receive value copies — never pointers.
type WorldStateCache struct {
	Turn          int
	TurnStartedAt int64 // unix ms — server-side anchor for the UI countdown
	Units         map[string]UnitSnapshot
	Regions       map[string]RegionState
	Paths         map[string]PathState
	UnitConfigs   map[string]config.UnitConfig // read-only after startup
	LightView     LightSideView
	DarkView      DarkSideView

	// Winner/WinCause are set once the game ends so /game/state reflects
	// game-over even if the live GameOver SSE event was dropped. Empty while
	// the game is ongoing; cleared on a new game (turn resets to 0).
	Winner   string
	WinCause string
}
