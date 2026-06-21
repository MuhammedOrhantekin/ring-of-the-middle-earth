package pipeline

import (
	"context"
	"sort"
	"sync"
	"time"

	"ring-of-the-middle-earth/internal/config"
	"ring-of-the-middle-earth/internal/game"
)

// RouteRiskOptions tunes Pipeline 1.
type RouteRiskOptions struct {
	Workers int           // default 4 (spec §32)
	Buffer  int           // default 20 (spec §32)
	Timeout time.Duration // default 2s (spec §32 — partial result on expiry)
}

func defaultRouteOpts(opts RouteRiskOptions) RouteRiskOptions {
	// Zero values mean "use the assignment defaults" so tests and handlers can
	// pass RouteRiskOptions{} without repeating constants.
	if opts.Workers <= 0 {
		opts.Workers = 4
	}
	if opts.Buffer <= 0 {
		opts.Buffer = 20
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Second
	}
	return opts
}

// ComputeRouteRisk runs Pipeline 1 (spec §32):
//
//	Dispatcher → buffered chan (cap=Buffer) → 4 workers
//	          → unbuffered chan → Aggregator → Deliverer
//
// Each worker receives a value copy of the cache plus one candidate and
// computes the risk score. Cancellation uses ctx + or-done. Shutdown
// uses sync.WaitGroup at every stage boundary. Timeout produces a
// partial result (the Partial flag is set on routes that didn't finish).
func ComputeRouteRisk(
	ctx context.Context,
	cache game.WorldStateCache,
	graph *game.Graph,
	paths map[string]config.PathConfig,
	candidates []RouteCandidate,
	opts RouteRiskOptions,
) RankedRouteList {
	o := defaultRouteOpts(opts)
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()

	in := make(chan RouteCandidate, o.Buffer)
	out := make(chan ScoredRoute)

	var dispatchWG, workerWG sync.WaitGroup

	// Dispatcher
	dispatchWG.Add(1)
	go func() {
		defer dispatchWG.Done()
		defer close(in)
		for _, c := range candidates {
			select {
			case <-ctx.Done():
				return
			case in <- c:
			}
		}
	}()

	// Workers
	for i := 0; i < o.Workers; i++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case c, ok := <-in:
					if !ok {
						return
					}
					score := riskScoreForRoute(cache, graph, paths, c)
					select {
					case <-ctx.Done():
						return
					case out <- ScoredRoute{Name: c.Name, Paths: c.Paths, Risk: score}:
					}
				}
			}
		}()
	}

	// Closer
	go func() {
		workerWG.Wait()
		close(out)
	}()

	// Aggregator
	scored := make([]ScoredRoute, 0, len(candidates))
	seen := make(map[string]bool)
	timedOut := false
collect:
	for {
		select {
		case sc, ok := <-out:
			if !ok {
				break collect
			}
			scored = append(scored, sc)
			seen[sc.Name] = true
		case <-ctx.Done():
			timedOut = true
			break collect
		}
	}

	// Deliverer: sort by risk ascending, mark missing candidates partial.
	if timedOut {
		for _, c := range candidates {
			if !seen[c.Name] {
				scored = append(scored, ScoredRoute{Name: c.Name, Paths: c.Paths, Partial: true})
			}
		}
	}
	sort.Slice(scored, func(i, j int) bool { return scored[i].Risk < scored[j].Risk })

	result := RankedRouteList{Routes: scored}
	if len(scored) > 0 && !scored[0].Partial {
		r := scored[0]
		result.Recommended = &r
	}
	if timedOut {
		result.Warnings = append(result.Warnings, "computation timed out — partial result")
	}

	dispatchWG.Wait()
	return result
}

// riskScoreForRoute applies the spec §32 formula:
//
//	sum(region.threatLevel for each destination region)
//	+ sum(path.surveillanceLevel for each path) * 3
//	+ count(BLOCKED paths)    * 5
//	+ count(THREATENED paths) * 2
//	+ nazgulProximityCount    * 2
func riskScoreForRoute(
	cache game.WorldStateCache,
	graph *game.Graph,
	paths map[string]config.PathConfig,
	cand RouteCandidate,
) int {
	score := 0
	routeRegions := make(map[string]struct{})

	for _, pathID := range cand.Paths {
		pc, ok := paths[pathID]
		if ok {
			routeRegions[pc.From] = struct{}{}
			routeRegions[pc.To] = struct{}{}
			// destination region = path.to (where the unit ends up)
			if region, ok := cache.Regions[pc.To]; ok {
				score += region.ThreatLevel
			}
		}
		if ps, ok := cache.Paths[pathID]; ok {
			score += ps.SurveillanceLevel * 3
			switch ps.Status {
			case game.PathBlocked:
				score += 5
			case game.PathThreatened:
				score += 2
			}
		}
	}

	// Nazgul proximity: any Nazgul within 2 hops of any route region.
	score += nazgulProximity(cache, graph, routeRegions) * 2
	return score
}

func nazgulProximity(cache game.WorldStateCache, graph *game.Graph, routeRegions map[string]struct{}) int {
	// Counts each active Nazgul at most once, even if multiple route regions
	// fall inside its two-hop search zone.
	count := 0
	for _, u := range cache.Units {
		if u.Config.Class != "Nazgul" || u.Config.Side != "SHADOW" || u.Status != game.UnitActive {
			continue
		}
		// Within 2 hops of any region in the route?
		if _, inRoute := routeRegions[u.CurrentRegion]; inRoute {
			count++
			continue
		}
		zone := graph.RegionsWithinHops(u.CurrentRegion, 2)
		for _, r := range zone {
			if _, ok := routeRegions[r]; ok {
				count++
				break
			}
		}
	}
	return count
}
