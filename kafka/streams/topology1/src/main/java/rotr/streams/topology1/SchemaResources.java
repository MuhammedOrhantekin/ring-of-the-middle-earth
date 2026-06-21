package rotr.streams.topology1;

import org.apache.avro.Schema;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * Loads Avro schemas bundled into the topology1 jar (copied from kafka/schemas
 * at build time via maven-resources). Used to build output GenericRecords for
 * the OrderValidated and DLQEntry sinks.
 */
public final class SchemaResources {

    public static final Schema ORDER_VALIDATED = load("schemas/OrderValidated.avsc");
    public static final Schema DLQ_ENTRY       = load("schemas/DLQEntry.avsc");
    public static final Schema ORDER_SUBMITTED = load("schemas/OrderSubmitted.avsc");

    private SchemaResources() {}

    private static Schema load(String classpath) {
        try (InputStream is = SchemaResources.class.getClassLoader().getResourceAsStream(classpath)) {
            if (is == null) {
                throw new IllegalStateException("Missing schema resource: " + classpath);
            }
            String json = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            return new Schema.Parser().parse(json);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load schema " + classpath, e);
        }
    }
}
