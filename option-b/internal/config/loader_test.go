package config

import "testing"

// The last key=value pair on a config block line is terminated by the comma
// after the closing brace, not by the brace itself, so the brace used to glue
// onto the value ("cost=2 }," parsed as "2 }" → 0). That silently made every
// path cost 0, i.e. traversable in a single turn. Guard the parse here.
func TestParsePairsStripsTrailingBrace(t *testing.T) {
	cases := []struct {
		name, line, key, want string
	}{
		{"path with trailing comma", `{ pathId="bree-to-rivendell", from="bree", to="rivendell", cost=2 },`, "cost", "2"},
		{"path without trailing comma", `{ pathId="x", from="a", to="b", cost=2 }`, "cost", "2"},
		{"region last field", `{ regionId="fords-of-isen", name="Fords of Isen", startThreat=2 },`, "startThreat", "2"},
		{"quoted name keeps inner space", `{ regionId="r", name="Fords of Isen" },`, "name", "Fords of Isen"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := make(map[string]string)
			parsePairs(c.line, m)
			if got := m[c.key]; got != c.want {
				t.Fatalf("%s = %q, want %q", c.key, got, c.want)
			}
		})
	}
}

func TestParsePairsKeepsArrayValue(t *testing.T) {
	m := make(map[string]string)
	parsePairs(`{ id="saruman", maiaAbilityPaths=["a","b","c"] }`, m)
	if got := m["maiaAbilityPaths"]; got != `["a","b","c"]` {
		t.Fatalf("maiaAbilityPaths = %q, want %q", got, `["a","b","c"]`)
	}
}
