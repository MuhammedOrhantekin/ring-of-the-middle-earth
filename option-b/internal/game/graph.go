package game

import "ring-of-the-middle-earth/internal/config"

// Graph is an adjacency list built from PathConfigs.
// All paths are bidirectional.
type Graph struct {
	edges map[string][]edge
}

// edge is one directed adjacency entry. NewGraph stores both directions for
// every path because movement and searches treat the map as bidirectional.
type edge struct {
	to   string
	cost int
}

// NewGraph builds the graph from the loaded path configs.
func NewGraph(paths map[string]config.PathConfig) *Graph {
	g := &Graph{edges: make(map[string][]edge)}
	for _, p := range paths {
		g.edges[p.From] = append(g.edges[p.From], edge{to: p.To, cost: p.Cost})
		g.edges[p.To] = append(g.edges[p.To], edge{to: p.From, cost: p.Cost})
	}
	return g
}

// Distance returns the minimum number of hops between two regions (BFS, ignoring cost).
// Returns -1 if unreachable.
func (g *Graph) Distance(from, to string) int {
	if from == to {
		return 0
	}
	visited := map[string]bool{from: true}
	queue := []string{from}
	dist := 0
	for len(queue) > 0 {
		dist++
		next := []string{}
		for _, cur := range queue {
			for _, e := range g.edges[cur] {
				if e.to == to {
					return dist
				}
				if !visited[e.to] {
					visited[e.to] = true
					next = append(next, e.to)
				}
			}
		}
		queue = next
	}
	return -1
}

// ShortestPathCost returns the minimum turn cost (sum of path.cost) between two regions.
// Uses Dijkstra with path costs.
func (g *Graph) ShortestPathCost(from, to string) int {
	dist := map[string]int{from: 0}
	visited := map[string]bool{}
	queue := []string{from}

	for len(queue) > 0 {
		cur := popMin(queue, dist)
		queue = remove(queue, cur)
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if cur == to {
			return dist[to]
		}
		for _, e := range g.edges[cur] {
			nd := dist[cur] + e.cost
			if d, ok := dist[e.to]; !ok || nd < d {
				dist[e.to] = nd
				queue = append(queue, e.to)
			}
		}
	}
	if d, ok := dist[to]; ok {
		return d
	}
	return -1
}

// Neighbors returns all directly adjacent region IDs.
func (g *Graph) Neighbors(region string) []string {
	var result []string
	for _, e := range g.edges[region] {
		result = append(result, e.to)
	}
	return result
}

// RegionsWithinHops returns all regions reachable within maxHops hops from start.
func (g *Graph) RegionsWithinHops(start string, maxHops int) []string {
	visited := map[string]bool{start: true}
	queue := []string{start}
	var result []string
	for hop := 0; hop < maxHops && len(queue) > 0; hop++ {
		next := []string{}
		for _, cur := range queue {
			for _, e := range g.edges[cur] {
				if !visited[e.to] {
					visited[e.to] = true
					next = append(next, e.to)
					result = append(result, e.to)
				}
			}
		}
		queue = next
	}
	return result
}

func popMin(queue []string, dist map[string]int) string {
	// Small graph, simple linear scan is clearer than adding a heap.
	best := queue[0]
	for _, r := range queue[1:] {
		if dist[r] < dist[best] {
			best = r
		}
	}
	return best
}

func remove(queue []string, s string) []string {
	// Dijkstra's queue is a slice because the map is tiny and deterministic
	// readability matters more than a priority-queue abstraction here.
	for i, v := range queue {
		if v == s {
			return append(queue[:i], queue[i+1:]...)
		}
	}
	return queue
}
