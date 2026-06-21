package rotr.streams.topology1;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Transformer;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Locale;

/**
 * Applies the 8 validation rules from Part 2 §11 in order.
 * First failure stops the chain and emits a DLQEntry record.
 * If every rule passes, emits an OrderValidated record
 * (routeRiskScore is null — Topology 2 enriches it for ASSIGN_ROUTE/REDIRECT_UNIT).
 *
 * Output values use distinct Avro schemas — the downstream split() routes
 * them to game.orders.validated vs game.dlq based on schema name.
 */
public final class OrderValidatorTransformer
        implements Transformer<String, GenericRecord, KeyValue<String, GenericRecord>> {

    private static final Logger LOG = LoggerFactory.getLogger(OrderValidatorTransformer.class);

    private static final String STORE_TURN   = "TurnKTable";
    private static final String STORE_UNIT   = "UnitKTable";
    private static final String STORE_PATH   = "PathKTable";
    private static final String STORE_REGION = "RegionKTable";
    private static final String STORE_DUP    = "DuplicateGuard";

    private final MapData map;

    private ProcessorContext ctx;
    private ReadOnlyKeyValueStore<String, GenericRecord> turnStore;
    private ReadOnlyKeyValueStore<String, GenericRecord> unitStore;
    private ReadOnlyKeyValueStore<String, GenericRecord> pathStore;
    private ReadOnlyKeyValueStore<String, GenericRecord> regionStore;
    private KeyValueStore<String, Integer> dupGuard;

    public OrderValidatorTransformer(MapData map) {
        this.map = map;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void init(ProcessorContext context) {
        this.ctx = context;
        this.turnStore   = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore(STORE_TURN);
        this.unitStore   = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore(STORE_UNIT);
        this.pathStore   = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore(STORE_PATH);
        this.regionStore = (ReadOnlyKeyValueStore<String, GenericRecord>) context.getStateStore(STORE_REGION);
        this.dupGuard    = (KeyValueStore<String, Integer>) context.getStateStore(STORE_DUP);
    }

    @Override
    public KeyValue<String, GenericRecord> transform(String key, GenericRecord order) {
        if (order == null) return null;
        String schemaName = order.getSchema().getName();
        if ("SessionReset".equals(schemaName)) {
            clearDuplicateGuard();
            LOG.info("DuplicateGuard cleared after SessionReset");
            return null;
        }
        if (!"OrderSubmitted".equals(schemaName)) {
            return null;
        }

        // Avro keeps the outer order shape stable; PayloadParser reads the
        // flexible order-specific fields from the bytes payload.
        int orderTurn       = ((Number) order.get("turn")).intValue();
        String playerId     = order.get("playerId").toString();
        String unitId       = order.get("unitId").toString();
        String orderType    = order.get("orderType").toString();
        long timestamp      = ((Number) order.get("timestamp")).longValue();
        PayloadParser pp    = PayloadParser.parse(order.get("payload"));

        // Rule 1: WRONG_TURN
        GenericRecord session = turnStore.get("current");
        int currentTurn = session == null ? -1 : ((Number) session.get("currentTurn")).intValue();
        long sessionEpoch = session == null ? -1L : ((Number) session.get("timestamp")).longValue();
        if (orderTurn != currentTurn) {
            return dlq(order, "WRONG_TURN",
                    "order.turn=" + orderTurn + " currentTurn=" + currentTurn);
        }

        // Rule 2: NOT_YOUR_UNIT (also covers unknown unit)
        GenericRecord unit = unitStore.get(unitId);
        if (unit == null) {
            return dlq(order, "NOT_YOUR_UNIT", "unknown unit " + unitId);
        }
        String unitSide = unit.get("side").toString();
        String playerSide = sideOfPlayer(playerId);
        if (!unitSide.equals(playerSide)) {
            return dlq(order, "NOT_YOUR_UNIT",
                    playerId + "(" + playerSide + ") cannot command "
                            + unitSide + " unit " + unitId);
        }

        // Rule 3: Ring Bearer route — first path BLOCKED. (Path status lives in
        // the PathKTable, which is NOT side-stripped, so this is checkable here.)
        boolean isRingBearer = "RingBearer".equals(unit.get("unitClass").toString());
        boolean isAssign = "ASSIGN_ROUTE".equals(orderType);
        boolean isRedirect = "REDIRECT_UNIT".equals(orderType);
        if (isRingBearer && (isAssign || isRedirect)) {
            List<String> submittedPath = isAssign ? pp.pathIds() : pp.newPathIds();
            if (!submittedPath.isEmpty()) {
                String nextPath = submittedPath.get(0);
                GenericRecord p = pathStore.get(nextPath);
                if (p != null && "BLOCKED".equals(p.get("status").toString())) {
                    return dlq(order, "PATH_BLOCKED",
                            "next path " + nextPath + " is BLOCKED");
                }
            }
            // Rule 4 (redirect must stay within the assigned route) is NOT checked
            // here: the Ring Bearer's route is stripped from game.events.unit
            // (spec §5.2), so the UnitKTable can't see it. The Go engine — which
            // holds the true Ring Bearer route — enforces Rule 4 in ProcessTurn.
        }

        // Rule 5: BLOCK_PATH / SEARCH_PATH endpoint check
        if ("BLOCK_PATH".equals(orderType) || "SEARCH_PATH".equals(orderType)) {
            String targetPathId = pp.pathId();
            String[] endpoints = map.endpointsOf(targetPathId);
            if (endpoints == null) {
                return dlq(order, "INVALID_PATH", "unknown path " + targetPathId);
            }
            String unitRegion = unit.get("currentRegion").toString();
            if (!unitRegion.equals(endpoints[0]) && !unitRegion.equals(endpoints[1])) {
                return dlq(order, "UNIT_NOT_ADJACENT",
                        unitId + "@" + unitRegion + " not at endpoint of " + targetPathId);
            }
        }

        // Rule 6: ATTACK_REGION adjacency + enemy control
        if ("ATTACK_REGION".equals(orderType)) {
            String target = pp.targetRegion();
            if (target.isEmpty()) {
                return dlq(order, "INVALID_TARGET", "missing targetRegion");
            }
            String unitRegion = unit.get("currentRegion").toString();
            if (!map.adjacent(unitRegion, target)) {
                return dlq(order, "INVALID_TARGET",
                        target + " not adjacent to " + unitRegion);
            }
            GenericRecord regionState = regionStore.get(target);
            String control = regionState == null
                    ? "NEUTRAL"
                    : regionState.get("control").toString();
            if (!isEnemyControl(playerSide, control)) {
                return dlq(order, "INVALID_TARGET",
                        target + " is " + control + " — not enemy-controlled");
            }
        }

        // Rule 7: MAIA_ABILITY cooldown + spec §3.5 path-state requirement
        if ("MAIA_ABILITY".equals(orderType)) {
            int cd = ((Number) unit.get("cooldownCounter")).intValue();
            if (cd > 0) {
                return dlq(order, "ABILITY_ON_COOLDOWN",
                        unitId + " cooldown=" + cd);
            }
            // Gandalf (FREE_PEOPLES Maia) — target path must currently be BLOCKED (§3.5).
            // Saruman (SHADOW Maia) — target path may be OPEN, THREATENED, or BLOCKED (§3.5).
            String targetPathId = pp.targetPathId();
            if (targetPathId == null || targetPathId.isEmpty()) {
                return dlq(order, "INVALID_PATH", "MAIA_ABILITY missing targetPathId");
            }
            GenericRecord targetPath = pathStore.get(targetPathId);
            if (targetPath == null) {
                return dlq(order, "INVALID_PATH", "unknown path " + targetPathId);
            }
            String pathStatus = targetPath.get("status").toString();
            if ("FREE_PEOPLES".equals(unitSide)) {
                if (!"BLOCKED".equals(pathStatus)) {
                    return dlq(order, "INVALID_PATH",
                            "Gandalf MAIA_ABILITY requires BLOCKED path; "
                                    + targetPathId + " is " + pathStatus);
                }
            }
        }

        // Rule 8: DUPLICATE_UNIT_ORDER — same unitId already had an order
        // this turn within the current session. The session timestamp is
        // included in the DuplicateGuard key so stale turn-0 entries from a
        // previous /game/start cannot block the next game's first order.
        String dupKey = unitId + "@" + sessionEpoch;
        Integer lastTurn = dupGuard.get(dupKey);
        if (lastTurn != null && lastTurn == orderTurn) {
            return dlq(order, "DUPLICATE_UNIT_ORDER",
                    unitId + " already has an order on turn " + orderTurn);
        }
        dupGuard.put(dupKey, orderTurn);

        // All rules passed → emit OrderValidated (routeRiskScore=null; Topology 2 enriches).
        GenericRecord out = new GenericData.Record(SchemaResources.ORDER_VALIDATED);
        out.put("playerId",       playerId);
        out.put("unitId",         unitId);
        out.put("orderType",      orderType);
        out.put("payload",        order.get("payload"));
        out.put("turn",           orderTurn);
        out.put("timestamp",      timestamp);
        out.put("routeRiskScore", null);
        return KeyValue.pair(unitId, out);
    }

    @Override
    public void close() {
        // no-op
    }

    // -- helpers ----------------------------------------------------------

    private void clearDuplicateGuard() {
        List<String> keys = new java.util.ArrayList<>();
        try (KeyValueIterator<String, Integer> it = dupGuard.all()) {
            while (it.hasNext()) {
                keys.add(it.next().key);
            }
        }
        for (String k : keys) {
            dupGuard.delete(k);
        }
    }

    private KeyValue<String, GenericRecord> dlq(GenericRecord order,
                                                 String errorCode,
                                                 String message) {
        GenericRecord d = new GenericData.Record(SchemaResources.DLQ_ENTRY);
        d.put("originalTopic", "game.orders.raw");
        d.put("partition",     ctx == null ? -1 : ctx.partition());
        d.put("offset",        ctx == null ? -1L : ctx.offset());
        d.put("errorCode",     errorCode);
        d.put("errorMessage",  message);
        d.put("rawPayload",    encodeOriginal(order));
        d.put("timestamp",     System.currentTimeMillis());
        LOG.debug("DLQ {} unit={} turn={} cause={}",
                errorCode, order.get("unitId"), order.get("turn"), message);
        return KeyValue.pair(errorCode, d);
    }

    private static ByteBuffer encodeOriginal(GenericRecord order) {
        Object payload = order.get("payload");
        if (payload instanceof ByteBuffer bb) return bb.duplicate();
        if (payload instanceof byte[] b) return ByteBuffer.wrap(b);
        return ByteBuffer.allocate(0);
    }

    /**
     * Maps playerId to the side that player commands.
     * Convention used by the UI and engine:
     *   "LIGHT" / "FREE_PEOPLES" → FREE_PEOPLES
     *   "DARK"  / "SHADOW"       → SHADOW
     */
    private static String sideOfPlayer(String playerId) {
        String p = playerId == null ? "" : playerId.toUpperCase(Locale.ROOT);
        return switch (p) {
            case "DARK", "SHADOW" -> "SHADOW";
            default               -> "FREE_PEOPLES";
        };
    }

    private static boolean isEnemyControl(String playerSide, String control) {
        // Neutral regions cannot be attacked by this rule; an attack target
        // must already be controlled by the opposite side.
        if ("FREE_PEOPLES".equals(playerSide)) return "SHADOW".equals(control);
        if ("SHADOW".equals(playerSide))       return "FREE_PEOPLES".equals(control);
        return false;
    }

    @SuppressWarnings("unchecked")
    private static List<String> readAssignedRoute(GenericRecord unit) {
        // GenericRecord returns Avro arrays as Java Lists. Convert each element
        // through toString so Utf8/String differences do not affect validation.
        Object r = unit.get("route");
        if (r instanceof List<?> raw) {
            List<String> out = new java.util.ArrayList<>(raw.size());
            for (Object o : raw) out.add(o.toString());
            return out;
        }
        return java.util.Collections.emptyList();
    }
}
