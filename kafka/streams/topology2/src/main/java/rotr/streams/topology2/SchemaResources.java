package rotr.streams.topology2;

import org.apache.avro.Schema;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * Loads the V3 OrderValidated schema (with threatenedPaths[] and blockedPaths[])
 * bundled into the topology2 jar at build time.
 */
public final class SchemaResources {

    public static final Schema ORDER_VALIDATED_V3 = load("schemas/OrderValidated-v3.avsc");

    private SchemaResources() {}

    private static Schema load(String classpath) {
        try (InputStream is = SchemaResources.class.getClassLoader().getResourceAsStream(classpath)) {
            if (is == null) throw new IllegalStateException("Missing schema resource: " + classpath);
            String json = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            return new Schema.Parser().parse(json);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load schema " + classpath, e);
        }
    }
}
