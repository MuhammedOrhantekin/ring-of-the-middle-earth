package rotr.streams.topology1;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.*;

/**
 * Static, immutable map snapshot loaded once at startup from map.conf.
 *
 * Used by validation rules 5 (path endpoint check) and 6 (adjacency check).
 * Region control is dynamic — sourced from the RegionKTable, not from here.
 */
public final class MapData {

    private static final Logger LOG = LoggerFactory.getLogger(MapData.class);

    /** pathId -> (from, to). */
    private final Map<String, String[]> pathEndpoints;
    /** regionId -> regionIds reachable by exactly one path. */
    private final Map<String, Set<String>> adjacency;
    /** pathId -> regionId pair adjacency lookup ("regionA|regionB" -> pathId). */
    private final Map<String, String> regionPairToPath;

    private MapData(Map<String, String[]> endpoints,
                    Map<String, Set<String>> adjacency,
                    Map<String, String> regionPairToPath) {
        this.pathEndpoints = endpoints;
        this.adjacency = adjacency;
        this.regionPairToPath = regionPairToPath;
    }

    public static MapData load(String path) {
        // Load once at startup. Dynamic state such as control/threat comes
        // from KTables, while topology validation only needs static topology.
        File f = new File(path);
        Config cfg = ConfigFactory.parseFile(f).resolve();
        Map<String, String[]> endpoints = new HashMap<>();
        Map<String, Set<String>> adj = new HashMap<>();
        Map<String, String> pair = new HashMap<>();

        for (Config p : cfg.getConfigList("paths")) {
            String id = p.getString("pathId");
            String from = p.getString("from");
            String to = p.getString("to");
            endpoints.put(id, new String[]{from, to});
            adj.computeIfAbsent(from, k -> new HashSet<>()).add(to);
            adj.computeIfAbsent(to, k -> new HashSet<>()).add(from);
            pair.put(regionPairKey(from, to), id);
        }
        LOG.info("Loaded map.conf: {} paths, {} regions in adjacency",
                endpoints.size(), adj.size());
        return new MapData(
                Collections.unmodifiableMap(endpoints),
                Collections.unmodifiableMap(adj),
                Collections.unmodifiableMap(pair));
    }

    /** Returns the two endpoint regions of the given path, or null if unknown. */
    public String[] endpointsOf(String pathId) {
        return pathEndpoints.get(pathId);
    }

    /** True iff the two regions are connected by exactly one direct path. */
    public boolean adjacent(String regionA, String regionB) {
        Set<String> n = adjacency.get(regionA);
        return n != null && n.contains(regionB);
    }

    /** Lookup pathId by the unordered region pair, or null if none. */
    public String pathBetween(String regionA, String regionB) {
        return regionPairToPath.get(regionPairKey(regionA, regionB));
    }

    private static String regionPairKey(String a, String b) {
        // Store unordered region pairs in one canonical form so A-B and B-A
        // lookups hit the same path id.
        return a.compareTo(b) <= 0 ? (a + "|" + b) : (b + "|" + a);
    }
}
