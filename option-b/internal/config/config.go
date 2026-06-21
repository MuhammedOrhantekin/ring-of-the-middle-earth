package config

// UnitConfig holds all static properties of a unit loaded from units.conf.
// No unit ID string literal appears in game logic — behaviour is driven entirely
// by reading these fields.
type UnitConfig struct {
	ID               string
	Name             string
	Class            string
	Side             string
	StartRegion      string
	Strength         int
	Leadership       bool
	LeadershipBonus  int
	Indestructible   bool
	DetectionRange   int
	Respawns         bool
	RespawnTurns     int
	Maia             bool
	MaiaAbilityPaths []string
	IgnoresFortress  bool
	CanFortify       bool
	Cooldown         int
}

// RegionConfig is the static map definition for one region. Runtime fields
// such as control changes and fortification timers live in game.RegionState.
type RegionConfig struct {
	RegionID     string
	Name         string
	Terrain      string
	SpecialRole  string
	StartControl string
	StartThreat  int
}

// PathConfig defines one bidirectional edge in the Middle Earth graph. Cost is
// the number of turns a routed unit needs to cross the path.
type PathConfig struct {
	PathID string
	From   string
	To     string
	Cost   int
}

// GameConfig is the complete immutable configuration loaded at startup and
// shared by handlers, engine, graph construction, and analysis pipelines.
type GameConfig struct {
	Units            map[string]UnitConfig
	Regions          map[string]RegionConfig
	Paths            map[string]PathConfig
	HiddenUntilTurn  int
	MaxTurns         int
	TurnDurationSecs int
}
