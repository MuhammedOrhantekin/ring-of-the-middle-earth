package pipeline

import (
	"context"
	"sync"
	"time"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// InterceptOptions tunes Pipeline 2.
type InterceptOptions struct {
	Workers int           // default 4 (spec §33)
	Buffer  int           // default 30 (spec §33)
	Timeout time.Duration // default 2s
}

func defaultInterceptOpts(o InterceptOptions) InterceptOptions {
	// Keep caller options minimal: zero values become the spec's pipeline
	// defaults, while tests may override workers/buffers/timeouts explicitly.
	if o.Workers <= 0 {
		o.Workers = 4
	}
	if o.Buffer <= 0 {
		o.Buffer = 30
	}
	if o.Timeout <= 0 {
		o.Timeout = 2 * time.Second
	}
	return o
}

// interceptJob is a (Nazgul, route-candidate, target-region) triple.
// One job per Nazgul per region in the candidate route.
type interceptJob struct {
	UnitID      string
	UnitRegion  string
	Target      string
	Candidate   RouteCandidate
	RouteCost   int // sum of traversal costs to Target along the candidate
	RouteLength int // number of paths in the candidate
}

// ComputeIntercept runs Pipeline 2 (spec §33):
//
//	turnsToIntercept = graph.shortestPath(nazgul.region, routeRegion)
//	rbTurnsToReach   = sum of traversal costs to that region
//	interceptWindow  = rbTurnsToReach - turnsToIntercept
//	score = interceptWindow >= 0 ? 1.0 - turnsToIntercept/routeLength : 0.0
func ComputeIntercept(
	ctx context.Context,
	cache game.WorldStateCache,
	graph *game.Graph,
	paths map[string]config.PathConfig,
	candidates []RouteCandidate,
	opts InterceptOptions,
) InterceptPlan {
	o := defaultInterceptOpts(opts)
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()

	jobs := buildInterceptJobs(cache, paths, candidates)

	in := make(chan interceptJob, o.Buffer)
	out := make(chan InterceptEntry)

	var dispatchWG, workerWG sync.WaitGroup

	dispatchWG.Add(1)
	go func() {
		defer dispatchWG.Done()
		defer close(in)
		for _, j := range jobs {
			select {
			case <-ctx.Done():
				return
			case in <- j:
			}
		}
	}()

	for i := 0; i < o.Workers; i++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case j, ok := <-in:
					if !ok {
						return
					}
					entry := scoreInterceptJob(graph, j)
					select {
					case <-ctx.Done():
						return
					case out <- entry:
					}
				}
			}
		}()
	}

	go func() {
		workerWG.Wait()
		close(out)
	}()

	// Aggregator: keep the best entry per unit (highest score wins).
	best := make(map[string]InterceptEntry)
	timedOut := false
collect:
	for {
		select {
		case e, ok := <-out:
			if !ok {
				break collect
			}
			if cur, exists := best[e.UnitID]; !exists || e.Score > cur.Score {
				best[e.UnitID] = e
			}
		case <-ctx.Done():
			timedOut = true
			break collect
		}
	}

	plan := InterceptPlan{ByUnit: make([]InterceptEntry, 0, len(best))}
	for _, e := range best {
		plan.ByUnit = append(plan.ByUnit, e)
	}
	if timedOut {
		plan.Warnings = append(plan.Warnings, "computation timed out — partial result")
	}

	dispatchWG.Wait()
	return plan
}

// buildInterceptJobs explodes the candidates into per-(nazgul, target)
// jobs. Each path in a candidate contributes its destination region as
// a target; route cost up to that point is the sum of traversal costs.
func buildInterceptJobs(
	cache game.WorldStateCache,
	paths map[string]config.PathConfig,
	candidates []RouteCandidate,
) []interceptJob {
	var nazgul []game.UnitSnapshot
	for _, u := range cache.Units {
		if u.Config.Class == "Nazgul" && u.Config.Side == "SHADOW" && u.Status == game.UnitActive {
			nazgul = append(nazgul, u)
		}
	}

	var jobs []interceptJob
	for _, cand := range candidates {
		cumCost := 0
		for _, pathID := range cand.Paths {
			pc, ok := paths[pathID]
			if !ok {
				continue
			}
			cumCost += pc.Cost
			for _, n := range nazgul {
				jobs = append(jobs, interceptJob{
					UnitID:      n.UnitID,
					UnitRegion:  n.CurrentRegion,
					Target:      pc.To,
					Candidate:   cand,
					RouteCost:   cumCost,
					RouteLength: len(cand.Paths),
				})
			}
		}
	}
	return jobs
}

func scoreInterceptJob(graph *game.Graph, j interceptJob) InterceptEntry {
	// A positive window means the Nazgul can arrive no later than the Ring
	// Bearer; the score favors nearer interceptions on shorter candidate routes.
	tti := graph.ShortestPathCost(j.UnitRegion, j.Target)
	if tti < 0 {
		return InterceptEntry{UnitID: j.UnitID, TargetRegion: j.Target, Score: 0.0}
	}
	window := j.RouteCost - tti
	score := 0.0
	if window >= 0 && j.RouteLength > 0 {
		score = 1.0 - float64(tti)/float64(j.RouteLength)
		if score < 0 {
			score = 0
		}
	}
	return InterceptEntry{UnitID: j.UnitID, TargetRegion: j.Target, Score: score}
}
