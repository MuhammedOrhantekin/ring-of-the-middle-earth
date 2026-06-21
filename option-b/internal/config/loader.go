package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Load reads units.conf and map.conf from the given directory and returns a
// GameConfig. Both config files are intentionally small HOCON-like lists, so
// this loader keeps parsing local and dependency-light.
func Load(dir string) (*GameConfig, error) {
	gc := &GameConfig{
		Units:   make(map[string]UnitConfig),
		Regions: make(map[string]RegionConfig),
		Paths:   make(map[string]PathConfig),
	}

	if err := loadUnits(dir+"/units.conf", gc); err != nil {
		return nil, fmt.Errorf("units.conf: %w", err)
	}
	if err := loadMap(dir+"/map.conf", gc); err != nil {
		return nil, fmt.Errorf("map.conf: %w", err)
	}
	return gc, nil
}

// loadUnits parses the HOCON-like units.conf into GameConfig.
func loadUnits(path string, gc *GameConfig) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	// Defaults
	gc.HiddenUntilTurn = 3
	gc.MaxTurns = 40
	gc.TurnDurationSecs = 60

	var blockBuf string
	inBlock := false
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !inBlock {
			if strings.HasPrefix(line, "hidden-until-turn") {
				gc.HiddenUntilTurn = parseInt(valueAfterEq(line))
				continue
			}
			if strings.HasPrefix(line, "max-turns") {
				gc.MaxTurns = parseInt(valueAfterEq(line))
				continue
			}
			if strings.HasPrefix(line, "turn-duration-seconds") {
				gc.TurnDurationSecs = parseInt(valueAfterEq(line))
				continue
			}
		}
		if strings.Contains(line, "{") {
			blockBuf = line
			inBlock = true
		} else if inBlock {
			blockBuf += " " + line
		}
		if inBlock && strings.Contains(line, "}") {
			m := make(map[string]string)
			parsePairs(blockBuf, m)
			u := buildUnit(m)
			gc.Units[u.ID] = u
			blockBuf = ""
			inBlock = false
		}
	}
	return scanner.Err()
}

// loadMap parses regions and paths from map.conf into the shared GameConfig.
func loadMap(path string, gc *GameConfig) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	var section string
	var current map[string]string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "regions") {
			section = "regions"
			continue
		}
		if strings.HasPrefix(line, "paths") {
			section = "paths"
			continue
		}
		// A single line may contain a complete block: { regionId="...", ... }
		// Open a new collector if we see '{' and finalise immediately if
		// the same line closes with '}'.
		if strings.HasPrefix(line, "{") {
			current = make(map[string]string)
			parsePairs(line, current)
			// If the block also closes on this line, finalise now —
			// otherwise wait for a later "}".
			if !strings.Contains(line, "}") {
				continue
			}
		} else if current != nil {
			parsePairs(line, current)
		}

		// Finalisation: line contains "}" and we have an open collector.
		if current != nil && strings.Contains(line, "}") {
			switch section {
			case "regions":
				r := buildRegion(current)
				gc.Regions[r.RegionID] = r
			case "paths":
				p := buildPath(current)
				gc.Paths[p.PathID] = p
			}
			current = nil
		}
	}
	return scanner.Err()
}

func valueAfterEq(line string) string {
	// Handles simple top-level assignments such as max-turns = 40.
	parts := strings.SplitN(line, "=", 2)
	if len(parts) < 2 {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func parsePairs(line string, m map[string]string) {
	// The config entries are comma-separated key=value pairs. Array values
	// like maiaAbilityPaths=["a","b","c"] are kept intact (not split at
	// commas inside brackets).
	line = strings.Trim(line, "{} ")
	var key, val string
	depth := 0 // bracket nesting depth
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if ch == '[' {
			depth++
			val += string(ch)
		} else if ch == ']' {
			depth--
			val += string(ch)
		} else if ch == '=' && key == "" && depth == 0 {
			key = strings.TrimSpace(val)
			val = ""
		} else if ch == ',' && depth == 0 {
			if key != "" {
				m[key] = cleanValue(val)
			}
			key = ""
			val = ""
		} else {
			val += string(ch)
		}
	}
	if key != "" {
		m[key] = cleanValue(val)
	}
}

// cleanValue normalises one parsed value. Besides surrounding quotes and
// whitespace it also strips trailing block punctuation: the last pair on a
// line carries the closing "}" (and the array bracket can pick up a stray
// "}" too) because the comma — not the brace — terminates the entry, so
// loadMap/loadUnits never split it off. Without this, the final field on
// every block (e.g. path `cost`, region `startThreat`) parsed to its zero
// value, which silently made every path traversable in a single turn.
func cleanValue(val string) string {
	v := strings.TrimSpace(val)
	v = strings.TrimRight(v, " }")
	return strings.Trim(v, "\"")
}

func buildUnit(m map[string]string) UnitConfig {
	// Missing fields intentionally become zero values; the game rules treat
	// absent booleans/numbers as disabled features.
	u := UnitConfig{
		ID:              m["id"],
		Name:            m["name"],
		Class:           m["class"],
		Side:            m["side"],
		StartRegion:     m["start"],
		Strength:        parseInt(m["strength"]),
		Leadership:      parseBool(m["leadership"]),
		LeadershipBonus: parseInt(m["leadershipBonus"]),
		Indestructible:  parseBool(m["indestructible"]),
		DetectionRange:  parseInt(m["detectionRange"]),
		Respawns:        parseBool(m["respawns"]),
		RespawnTurns:    parseInt(m["respawnTurns"]),
		Maia:            parseBool(m["maia"]),
		IgnoresFortress: parseBool(m["ignoresFortress"]),
		CanFortify:      parseBool(m["canFortify"]),
		Cooldown:        parseInt(m["cooldown"]),
	}
	if raw, ok := m["maiaAbilityPaths"]; ok {
		raw = strings.Trim(raw, "[]")
		for _, p := range strings.Split(raw, ",") {
			p = strings.Trim(strings.TrimSpace(p), "\"")
			if p != "" {
				u.MaiaAbilityPaths = append(u.MaiaAbilityPaths, p)
			}
		}
	}
	return u
}

func buildRegion(m map[string]string) RegionConfig {
	// Region defaults stay explicit in map.conf, so this conversion is a thin
	// field mapping from string pairs into typed config.
	return RegionConfig{
		RegionID:     m["regionId"],
		Name:         m["name"],
		Terrain:      m["terrain"],
		SpecialRole:  m["specialRole"],
		StartControl: m["startControl"],
		StartThreat:  parseInt(m["startThreat"]),
	}
}

func buildPath(m map[string]string) PathConfig {
	// Paths are stored once in config but used bidirectionally by game.Graph.
	return PathConfig{
		PathID: m["pathId"],
		From:   m["from"],
		To:     m["to"],
		Cost:   parseInt(m["cost"]),
	}
}

func parseInt(s string) int {
	// Bad or empty numeric values fall back to zero. The checked config files
	// keep these values valid, and zero is a safe disabled/default value.
	v, _ := strconv.Atoi(strings.TrimSpace(s))
	return v
}

func parseBool(s string) bool {
	// Only the literal true enables a feature; everything else is false.
	return strings.TrimSpace(s) == "true"
}
