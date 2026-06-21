package rotr.streams.topology1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * OrderSubmitted.payload (Avro bytes) carries a UTF-8 JSON object whose
 * shape depends on orderType. This parser extracts the fields needed by
 * the validation rules.
 *
 * Conventions (must match what the engine and UI emit):
 *   ASSIGN_ROUTE       : {"pathIds":["..."]}
 *   REDIRECT_UNIT      : {"newPathIds":["..."]}
 *   BLOCK_PATH         : {"pathId":"..."}
 *   SEARCH_PATH        : {"pathId":"..."}
 *   MAIA_ABILITY       : {"pathId":"...","targetPathId":"..."}
 *   ATTACK_REGION      : {"targetRegion":"..."}
 *   REINFORCE_REGION   : {"targetRegion":"..."}
 *   FORTIFY_REGION     : {"targetRegion":"..."}
 *   DEPLOY_NAZGUL      : {"targetRegion":"..."}
 *   DESTROY_RING       : {}
 */
public final class PayloadParser {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final JsonNode root;

    private PayloadParser(JsonNode root) {
        this.root = root;
    }

    public static PayloadParser parse(Object payload) {
        try {
            byte[] bytes;
            if (payload instanceof ByteBuffer bb) {
                // duplicate() keeps the original Avro buffer position intact
                // for any downstream code that may still read it.
                bytes = new byte[bb.remaining()];
                bb.duplicate().get(bytes);
            } else if (payload instanceof byte[] b) {
                bytes = b;
            } else {
                bytes = new byte[0];
            }
            if (bytes.length == 0) {
                return new PayloadParser(MAPPER.createObjectNode());
            }
            return new PayloadParser(MAPPER.readTree(bytes));
        } catch (Exception e) {
            return new PayloadParser(MAPPER.createObjectNode());
        }
    }

    public List<String> pathIds() {
        return readStringArray("pathIds");
    }

    public List<String> newPathIds() {
        return readStringArray("newPathIds");
    }

    public String pathId() {
        JsonNode n = root.get("pathId");
        return n == null || n.isNull() ? "" : n.asText();
    }

    public String targetPathId() {
        JsonNode n = root.get("targetPathId");
        return n == null || n.isNull() ? "" : n.asText();
    }

    public String targetRegion() {
        JsonNode n = root.get("targetRegion");
        return n == null || n.isNull() ? "" : n.asText();
    }

    private List<String> readStringArray(String field) {
        // Missing or wrong-shaped fields are treated as empty, letting the
        // validator produce a rule-specific error instead of throwing here.
        JsonNode arr = root.get(field);
        if (arr == null || !arr.isArray()) return Collections.emptyList();
        List<String> out = new ArrayList<>(arr.size());
        for (JsonNode n : arr) out.add(n.asText());
        return out;
    }
}
