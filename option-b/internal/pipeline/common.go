package pipeline

// RouteCandidate is a sequence of pathIds the Light Side might assign
// to the Ring Bearer.
type RouteCandidate struct {
	Name  string   `json:"name"`
	Paths []string `json:"paths"`
}

// ScoredRoute is one candidate decorated with the Pipeline-1 risk score.
type ScoredRoute struct {
	Name     string  `json:"name"`
	Paths    []string `json:"paths"`
	Risk     int     `json:"risk"`
	Partial  bool    `json:"partial,omitempty"`
}

// RankedRouteList is the Pipeline-1 output (spec §32).
type RankedRouteList struct {
	Routes      []ScoredRoute `json:"routes"`
	Recommended *ScoredRoute  `json:"recommended,omitempty"`
	Warnings    []string      `json:"warnings,omitempty"`
}

// InterceptEntry pairs one Nazgul with its highest-scoring intercept.
type InterceptEntry struct {
	UnitID       string  `json:"unitId"`
	TargetRegion string  `json:"targetRegion"`
	Score        float64 `json:"score"`
}

// InterceptPlan is the Pipeline-2 output (spec §33).
type InterceptPlan struct {
	ByUnit   []InterceptEntry `json:"byUnit"`
	Warnings []string         `json:"warnings,omitempty"`
}
