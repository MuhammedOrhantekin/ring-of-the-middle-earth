package rotr.streams.topology2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Extracts the route fields from an OrderSubmitted/OrderValidated payload.
 *
 * Payload conventions (same as Topology 1):
 *   ASSIGN_ROUTE  : {"pathIds":["..."]}
 *   REDIRECT_UNIT : {"newPathIds":["..."]}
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
                // duplicate() reads without mutating the original Avro buffer.
                bytes = new byte[bb.remaining()];
                bb.duplicate().get(bytes);
            } else if (payload instanceof byte[] b) {
                bytes = b;
            } else {
                bytes = new byte[0];
            }
            if (bytes.length == 0) return new PayloadParser(MAPPER.createObjectNode());
            return new PayloadParser(MAPPER.readTree(bytes));
        } catch (Exception e) {
            return new PayloadParser(MAPPER.createObjectNode());
        }
    }

    public List<String> pathIds()    { return readStringArray("pathIds"); }
    public List<String> newPathIds() { return readStringArray("newPathIds"); }

    private List<String> readStringArray(String field) {
        // Missing route arrays simply score as an empty route.
        JsonNode arr = root.get(field);
        if (arr == null || !arr.isArray()) return Collections.emptyList();
        List<String> out = new ArrayList<>(arr.size());
        for (JsonNode n : arr) out.add(n.asText());
        return out;
    }
}
