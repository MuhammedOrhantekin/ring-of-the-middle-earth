package rotr.streams.topology1;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * Serde&lt;String&gt; that uses Confluent's KafkaAvroSerializer / Deserializer
 * under an Avro primitive {@code "string"} schema.
 *
 * Required because kafka-avro-console-producer always Avro-encodes the key
 * (magic byte + 4-byte schema id + Avro binary string). A plain
 * Serdes.String() would read those bytes as raw UTF-8 and produce garbled
 * state-store keys, breaking KTable lookups in the OrderValidatorTransformer.
 */
public final class AvroStringSerde implements Serde<String> {

    private final KafkaAvroSerializer avroSerializer;
    private final KafkaAvroDeserializer avroDeserializer;

    public AvroStringSerde(String schemaRegistryUrl) {
        this.avroSerializer = new KafkaAvroSerializer();
        this.avroDeserializer = new KafkaAvroDeserializer();
        Map<String, Object> cfg = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl
        );
        // isKey=true so the deserializer uses the {topic}-key subject.
        this.avroSerializer.configure(cfg, true);
        this.avroDeserializer.configure(cfg, true);
    }

    @Override
    public Serializer<String> serializer() {
        // Preserve the same Avro key format that the Go producers emit.
        return (topic, value) -> avroSerializer.serialize(topic, value);
    }

    @Override
    public Deserializer<String> deserializer() {
        // Schema Registry may return Utf8-like objects; toString normalizes
        // them to Java String for state-store keys.
        return (topic, bytes) -> {
            Object v = avroDeserializer.deserialize(topic, bytes);
            return v == null ? null : v.toString();
        };
    }
}
