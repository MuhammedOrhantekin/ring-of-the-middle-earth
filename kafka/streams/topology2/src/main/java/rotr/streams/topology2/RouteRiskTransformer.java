package rotr.streams.topology2;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Transformer;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Computes routeRiskScore per Part 2 §12:
 *
 *   routeRiskScore =
 *       sum(region.threatLevel       for each destination region in route)
 *     + sum(path.surveillanceLevel   for each path in route) * 3
 *     + count(THREATENED paths) * 2
 *     + count(BLOCKED paths)    * 5
 *     + nazgulProximityCount    * 2
 *
 * "destination region in route" → the `to` region of each path in the
 * route (the place the unit ends up after traversing that path).
 *
 * "nazgulProximityCount" → number of Nazgul (UnitSnapshot.unitClass="Nazgul"
 * and side="SHADOW" and status="ACTIVE") whose currentRegion is within
 * 2 graph hops of any region in the route.
 *
 * Attaches threatenedPaths[] and blockedPaths[] (V3 fields) alongside score.
 */
public final class RouteRiskTransformer
        implements Transformer<String, GenericRecord, KeyValue<String, GenericRecord>> {

    private static final Logger LOG = LoggerFactory.getLogger(RouteRiskTransformer.class);

    private static final int NAZGUL_PROXIMITY_HOPS = 2;

    private final MapData map;

    private ReadOnlyKeyValueStore<String, GenericRecord> pathStore;
    private ReadOnlyKeyValueStore<String, GenericRecord> regionStore;
    private ReadOnlyKeyValueStore<String, GenericRecord> unitStore;

    public RouteRiskTransformer(MapData map) {
        this.map = map;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void init(ProcessorContext context) {
        this.pathStore   = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore("PathKTable");
        this.regionStore = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore("RegionKTable");
        this.unitStore   = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore("UnitKTable");
    }

    @Override
    public KeyValue<String, GenericRecord> transform(String key, GenericRecord order) {
        if (order == null) return null;

        // Only route-changing orders reach this transformer; the selected list
        // depends on whether this is a first assignment or a redirect.
        String orderType = order.get("orderType").toString();
        PayloadParser pp = PayloadParser.parse(order.get("payload"));
        List<String> route = "ASSIGN_ROUTE".equals(orderType) ? pp.pathIds() : pp.newPathIds();
        if (route.isEmpty()) {
            // Nothing to score — still emit V3 record with zeros so downstream
            // sees the enrichment marker (routeRiskScore=0, empty arrays).
            return KeyValue.pair(key, enrich(order, 0, List.of(), List.of()));
        }

        int sumThreat = 0;
        int sumSurveillance = 0;
        int threatened = 0;
        int blocked = 0;
        List<String> threatenedPaths = new ArrayList<>();
        List<String> blockedPaths = new ArrayList<>();
        Set<String> routeRegions = new HashSet<>();

        for (String pathId : route) {
            String[] endpoints = map.endpointsOf(pathId);
            if (endpoints != null) {
                routeRegions.add(endpoints[0]);
                routeRegions.add(endpoints[1]);
                // Destination = the `to` endpoint of the path.
                GenericRecord region = regionStore.get(endpoints[1]);
                if (region != null) {
                    sumThreat += ((Number) region.get("threatLevel")).intValue();
                }
            }
            GenericRecord pathState = pathStore.get(pathId);
            if (pathState != null) {
                sumSurveillance += ((Number) pathState.get("surveillanceLevel")).intValue();
                String status = pathState.get("status").toString();
                if ("THREATENED".equals(status)) {
                    threatened++;
                    threatenedPaths.add(pathId);
                } else if ("BLOCKED".equals(status)) {
                    blocked++;
                    blockedPaths.add(pathId);
                }
            }
        }

        int nazgulProximity = countNazgulWithinHops(routeRegions, NAZGUL_PROXIMITY_HOPS);

        int score = sumThreat
                + sumSurveillance * 3
                + threatened * 2
                + blocked * 5
                + nazgulProximity * 2;

        LOG.debug("enriched unit={} type={} route={} score={} (threat={} surv={} thr={} blk={} nazgul={})",
                order.get("unitId"), orderType, route, score,
                sumThreat, sumSurveillance, threatened, blocked, nazgulProximity);

        return KeyValue.pair(key, enrich(order, score, threatenedPaths, blockedPaths));
    }

    @Override
    public void close() { /* no-op */ }

    private GenericRecord enrich(GenericRecord src, int score,
                                  List<String> threatenedPaths,
                                  List<String> blockedPaths) {
        // Emit the V3 schema so downstream consumers can see both the score
        // and the explanatory path lists.
        GenericRecord out = new GenericData.Record(SchemaResources.ORDER_VALIDATED_V3);
        out.put("playerId",        src.get("playerId"));
        out.put("unitId",          src.get("unitId"));
        out.put("orderType",       src.get("orderType"));
        out.put("payload",         src.get("payload"));
        out.put("turn",            src.get("turn"));
        out.put("timestamp",       src.get("timestamp"));
        out.put("routeRiskScore",  score);
        out.put("threatenedPaths", threatenedPaths);
        out.put("blockedPaths",    blockedPaths);
        return out;
    }

    private int countNazgulWithinHops(Set<String> routeRegions, int hops) {
        // Build one route proximity zone first, then scan the current UnitKTable
        // snapshots for active Shadow Nazgul inside that zone.
        Set<String> proximityZone = map.regionsWithinHops(routeRegions, hops);
        int count = 0;
        try (KeyValueIterator<String, GenericRecord> it = unitStore.all()) {
            while (it.hasNext()) {
                GenericRecord u = it.next().value;
                if (u == null) continue;
                if (!"Nazgul".equals(asString(u.get("unitClass")))) continue;
                if (!"SHADOW".equals(asString(u.get("side")))) continue;
                if (!"ACTIVE".equals(asString(u.get("status")))) continue;
                String region = asString(u.get("currentRegion"));
                if (region != null && proximityZone.contains(region)) {
                    count++;
                }
            }
        }
        return count;
    }

    private static String asString(Object o) {
        return o == null ? null : o.toString();
    }
}
