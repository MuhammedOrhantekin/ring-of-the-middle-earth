package api

import (
	"context"
	"encoding/json"
	"net/http"

	"ring-of-the-middle-earth/internal/cache"
	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/pipeline"
)

// AnalysisHandlers serves /analysis/routes (Light) and /analysis/intercept
// (Dark). Both endpoints kick off a pipeline (spec §32, §33), wait for
// the result (with the pipeline's own 2 s timeout), and return JSON.
type AnalysisHandlers struct {
	Cache *cache.Manager
	Graph *game.Graph
	Cfg   *config.GameConfig

	// RouteCandidates is the static list of routes the Light Side may
	// consider for the Ring Bearer. Loaded once at startup; the Pipeline 1
	// formula scores each one against the live cache snapshot.
	RouteCandidates []pipeline.RouteCandidate
}

// GET /analysis/routes  (Light Side only)
func (h *AnalysisHandlers) Routes(w http.ResponseWriter, r *http.Request) {
	if normalizeSide(r.URL.Query().Get("playerId")) == "DARK" {
		http.Error(w, "forbidden — Light Side analysis", http.StatusForbidden)
		return
	}
	// Snapshot first, then compute. Pipelines never read the live cache pointer,
	// so analysis cannot race with a turn update.
	snap := h.Cache.Snapshot()
	result := pipeline.ComputeRouteRisk(
		context.Background(),
		snap, h.Graph, h.Cfg.Paths,
		h.RouteCandidates,
		pipeline.RouteRiskOptions{},
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

// GET /analysis/intercept  (Dark Side only)
func (h *AnalysisHandlers) Intercept(w http.ResponseWriter, r *http.Request) {
	if normalizeSide(r.URL.Query().Get("playerId")) != "DARK" {
		http.Error(w, "forbidden — Dark Side analysis", http.StatusForbidden)
		return
	}
	// Dark-side analysis uses the same candidate routes but scores them as
	// possible interception targets for Nazgul.
	snap := h.Cache.Snapshot()
	plan := pipeline.ComputeIntercept(
		context.Background(),
		snap, h.Graph, h.Cfg.Paths,
		h.RouteCandidates,
		pipeline.InterceptOptions{},
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(plan)
}
