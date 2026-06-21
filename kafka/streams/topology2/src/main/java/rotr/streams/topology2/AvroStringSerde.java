package rotr.streams.topology2;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/** See rotr.streams.topology1.AvroStringSerde — same purpose, kept local
 * This local copy keeps topology2 as an independent Maven module and jar. */
public final class AvroStringSerde implements Serde<String> {

    private final KafkaAvroSerializer avroSerializer;
    private final KafkaAvroDeserializer avroDeserializer;

    public AvroStringSerde(String schemaRegistryUrl) {
        this.avroSerializer = new KafkaAvroSerializer();
        this.avroDeserializer = new KafkaAvroDeserializer();
        Map<String, Object> cfg = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl
        );
        this.avroSerializer.configure(cfg, true);
        this.avroDeserializer.configure(cfg, true);
    }

    @Override
    public Serializer<String> serializer() {
        // Keep key bytes compatible with Go producers and the Avro key subject.
        return (topic, value) -> avroSerializer.serialize(topic, value);
    }

    @Override
    public Deserializer<String> deserializer() {
        // Normalize Avro string-like values to Java String for KTable keys.
        return (topic, bytes) -> {
            Object v = avroDeserializer.deserialize(topic, bytes);
            return v == null ? null : v.toString();
        };
    }
}
