package rotr.streams.topology2;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.*;

/**
 * Static, immutable map snapshot loaded once at startup from map.conf.
 *
 * Topology 2 needs:
 *   - endpointsOf(pathId)         → path's destination region (for threatLevel sum)
 *   - regionsWithinHops(seed, n)  → BFS for nazgulProximityCount
 */
public final class MapData {

    private static final Logger LOG = LoggerFactory.getLogger(MapData.class);

    private final Map<String, String[]> pathEndpoints;
    private final Map<String, Set<String>> adjacency;

    private MapData(Map<String, String[]> endpoints, Map<String, Set<String>> adjacency) {
        this.pathEndpoints = endpoints;
        this.adjacency = adjacency;
    }

    public static MapData load(String path) {
        // Route-risk scoring needs only path endpoints and graph adjacency; all
        // mutable risk values come from Kafka state stores.
        File f = new File(path);
        Config cfg = ConfigFactory.parseFile(f).resolve();
        Map<String, String[]> endpoints = new HashMap<>();
        Map<String, Set<String>> adj = new HashMap<>();

        for (Config p : cfg.getConfigList("paths")) {
            String id = p.getString("pathId");
            String from = p.getString("from");
            String to = p.getString("to");
            endpoints.put(id, new String[]{from, to});
            adj.computeIfAbsent(from, k -> new HashSet<>()).add(to);
            adj.computeIfAbsent(to, k -> new HashSet<>()).add(from);
        }
        LOG.info("Loaded map.conf: {} paths, {} regions", endpoints.size(), adj.size());
        return new MapData(Collections.unmodifiableMap(endpoints),
                Collections.unmodifiableMap(adj));
    }

    public String[] endpointsOf(String pathId) {
        // Returns null for unknown path ids so the transformer can skip bad
        // input without stopping the stream thread.
        return pathEndpoints.get(pathId);
    }

    /** Returns every region within {@code maxHops} graph hops of the seed (inclusive of seed). */
    public Set<String> regionsWithinHops(Collection<String> seeds, int maxHops) {
        Set<String> visited = new HashSet<>(seeds);
        Set<String> frontier = new HashSet<>(seeds);
        for (int hop = 0; hop < maxHops; hop++) {
            Set<String> next = new HashSet<>();
            for (String r : frontier) {
                Set<String> n = adjacency.get(r);
                if (n == null) continue;
                for (String x : n) {
                    if (visited.add(x)) next.add(x);
                }
            }
            if (next.isEmpty()) break;
            frontier = next;
        }
        return visited;
    }
}
