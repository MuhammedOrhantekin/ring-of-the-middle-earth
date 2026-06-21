package rotr.streams.topology2;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;

import java.util.Map;

/**
 * Builds Topology 2 (Part 2 §12).
 *
 * Global state stores (one copy per Streams instance) so the transformer
 * can read them regardless of the partition assignment for the
 * game.orders.validated source.
 */
public final class RouteRiskTopology {

    private static final String TOPIC_ORDERS_VALIDATED = "game.orders.validated";
    private static final String TOPIC_EVENTS_UNIT      = "game.events.unit";
    private static final String TOPIC_EVENTS_PATH      = "game.events.path";
    private static final String TOPIC_EVENTS_REGION    = "game.events.region";

    private RouteRiskTopology() {}

    public static void build(StreamsBuilder builder, String schemaRegistryUrl, MapData map) {
        GenericAvroSerde valueSerde = configuredValueSerde(schemaRegistryUrl);
        AvroStringSerde keySerdeAvro = new AvroStringSerde(schemaRegistryUrl);

        // Global stores fed by the events topics (Avro keys).
        addGlobalKTableStore(builder, "PathKTable",   TOPIC_EVENTS_PATH,
                "PathState",    keySerdeAvro, valueSerde);
        addGlobalKTableStore(builder, "RegionKTable", TOPIC_EVENTS_REGION,
                "RegionState",  keySerdeAvro, valueSerde);
        addGlobalKTableStore(builder, "UnitKTable",   TOPIC_EVENTS_UNIT,
                "UnitSnapshot", keySerdeAvro, valueSerde);

        // game.orders.validated keys are plain Strings (Topology 1 emits with
        // Serdes.String()). Use a plain consumer; Produced for re-emit uses
        // the same.
        Consumed<String, GenericRecord> consumedStringKey =
                Consumed.with(Serdes.String(), valueSerde);
        Produced<String, GenericRecord> produced =
                Produced.with(Serdes.String(), valueSerde);

        KStream<String, GenericRecord> orders = builder.stream(TOPIC_ORDERS_VALIDATED, consumedStringKey);

        KStream<String, GenericRecord> filtered = orders.filter((k, v) -> {
            if (v == null) return false;
            String orderType = String.valueOf(v.get("orderType"));
            if (!"ASSIGN_ROUTE".equals(orderType) && !"REDIRECT_UNIT".equals(orderType)) {
                return false;
            }
            // Loop prevention: skip records already enriched.
            return v.get("routeRiskScore") == null;
        });

        // Global stores must NOT be listed in transform() — they are
        // auto-accessible. Topology 2 has no per-task stores at all.
        KStream<String, GenericRecord> enriched = filtered.transform(
                () -> new RouteRiskTransformer(map));

        enriched.to(TOPIC_ORDERS_VALIDATED, produced);
    }

    private static void addGlobalKTableStore(StreamsBuilder builder,
                                              String storeName,
                                              String sourceTopic,
                                              String snapshotSchemaName,
                                              Serde<String> keySerde,
                                              GenericAvroSerde valueSerde) {
        // A global store gives every stream task a full copy of the current
        // map/unit/path state, avoiding co-partitioning requirements.
        StoreBuilder<KeyValueStore<String, GenericRecord>> sb = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(storeName),
                Serdes.String(),
                valueSerde);
        ProcessorSupplier<String, GenericRecord, Void, Void> supplier =
                () -> new SnapshotFilterProcessor(storeName, snapshotSchemaName);
        builder.addGlobalStore(sb, sourceTopic, Consumed.with(keySerde, valueSerde), supplier);
    }

    private static final class SnapshotFilterProcessor
            implements Processor<String, GenericRecord, Void, Void> {

        private final String storeName;
        private final String snapshotSchemaName;
        private KeyValueStore<String, GenericRecord> store;

        SnapshotFilterProcessor(String storeName, String snapshotSchemaName) {
            this.storeName = storeName;
            this.snapshotSchemaName = snapshotSchemaName;
        }

        @Override
        public void init(ProcessorContext<Void, Void> context) {
            this.store = context.getStateStore(storeName);
        }

        @Override
        public void process(Record<String, GenericRecord> record) {
            GenericRecord v = record.value();
            if (v == null) return;
            if (!snapshotSchemaName.equals(v.getSchema().getName())) return;
            store.put(record.key(), v);
        }
    }

    private static GenericAvroSerde configuredValueSerde(String schemaRegistryUrl) {
        // Values are GenericRecord instances resolved through Schema Registry.
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(
                Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl),
                false);
        return serde;
    }
}
