package rotr.streams.topology1;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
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
 * Builds Topology 1 (Part 2 §11).
 *
 * Source: game.orders.raw  (per spec §11)
 * Sinks : game.orders.validated  /  game.dlq
 *
 * State stores (all global so every stream task sees the full content —
 * required because orders.raw has 3 partitions but session has 1, so the
 * tables are NOT co-partitioned with the order stream):
 *   TurnKTable   ← game.session         (SessionState records, key="current")
 *   UnitKTable   ← game.events.unit     (UnitSnapshot records, others filtered)
 *   PathKTable   ← game.events.path     (PathState records, others filtered)
 *   RegionKTable ← game.events.region   (RegionState records, others filtered)
 *
 * Plus a per-task DuplicateGuard for rule 8.
 */
public final class OrderValidationTopology {

    private static final String TOPIC_ORDERS_RAW       = "game.orders.raw";
    private static final String TOPIC_ORDERS_VALIDATED = "game.orders.validated";
    private static final String TOPIC_DLQ              = "game.dlq";
    private static final String TOPIC_SESSION          = "game.session";
    private static final String TOPIC_EVENTS_UNIT      = "game.events.unit";
    private static final String TOPIC_EVENTS_PATH      = "game.events.path";
    private static final String TOPIC_EVENTS_REGION    = "game.events.region";

    private OrderValidationTopology() {}

    public static void build(StreamsBuilder builder, String schemaRegistryUrl, MapData map) {
        GenericAvroSerde valueSerde = configuredValueSerde(schemaRegistryUrl);
        // Keys are written by kafka-avro-console-producer / Go engine using
        // Confluent's KafkaAvroSerializer (magic byte + schema id + Avro string).
        AvroStringSerde keySerde = new AvroStringSerde(schemaRegistryUrl);

        // ---- Global state stores (one copy per Streams instance) ---------
        addGlobalKTableStore(builder, "TurnKTable",   TOPIC_SESSION,
                "SessionState", keySerde, valueSerde);
        addGlobalKTableStore(builder, "UnitKTable",   TOPIC_EVENTS_UNIT,
                "UnitSnapshot", keySerde, valueSerde);
        addGlobalKTableStore(builder, "PathKTable",   TOPIC_EVENTS_PATH,
                "PathState",    keySerde, valueSerde);
        addGlobalKTableStore(builder, "RegionKTable", TOPIC_EVENTS_REGION,
                "RegionState",  keySerde, valueSerde);

        // ---- Per-task DuplicateGuard store (rule 8) ----------------------
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore("DuplicateGuard"),
                        Serdes.String(), Serdes.Integer()));

        // ---- Orders pipeline ---------------------------------------------
        Consumed<String, GenericRecord> consumed = Consumed.with(keySerde, valueSerde);
        // DLQ / validated output keys stay plain Strings.
        Produced<String, GenericRecord> produced = Produced.with(Serdes.String(), valueSerde);

        // Spec §11 mandates only one source: game.orders.raw. Cross-session
        // duplicate collisions are handled via the unitId@sessionEpoch
        // dupKey scheme — sessionEpoch is read from TurnKTable, so each
        // /game/start (new session.timestamp) naturally invalidates old
        // entries without needing a control topic.
        KStream<String, GenericRecord> orders = builder.stream(TOPIC_ORDERS_RAW, consumed);

        // Global stores must NOT be listed here — they are auto-accessible to
        // any processor. Only the per-task DuplicateGuard is connected.
        KStream<String, GenericRecord> results = orders.transform(
                () -> new OrderValidatorTransformer(map),
                "DuplicateGuard");

        results.split(Named.as("out-"))
                .branch(
                        (k, v) -> v != null && "OrderValidated".equals(v.getSchema().getName()),
                        Branched.withConsumer(s -> s.to(TOPIC_ORDERS_VALIDATED, produced)))
                .branch(
                        (k, v) -> v != null && "DLQEntry".equals(v.getSchema().getName()),
                        Branched.withConsumer(s -> s.to(TOPIC_DLQ, produced)))
                .defaultBranch();
    }

    /**
     * Registers a global state store fed by {@code sourceTopic}. Only records
     * whose Avro schema name equals {@code snapshotSchemaName} are written to
     * the store; other record types on the same topic (e.g. UnitMoved on
     * game.events.unit) are silently dropped at the global-store update.
     */
    private static void addGlobalKTableStore(StreamsBuilder builder,
                                              String storeName,
                                              String sourceTopic,
                                              String snapshotSchemaName,
                                              Serde<String> keySerde,
                                              GenericAvroSerde valueSerde) {
        StoreBuilder<KeyValueStore<String, GenericRecord>> sb = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(storeName),
                Serdes.String(),
                valueSerde);

        ProcessorSupplier<String, GenericRecord, Void, Void> supplier =
                () -> new SnapshotFilterProcessor(storeName, snapshotSchemaName);

        builder.addGlobalStore(sb, sourceTopic, Consumed.with(keySerde, valueSerde), supplier);
    }

    /**
     * Global-store update processor: writes only the matching snapshot record
     * type into the store, dropping everything else.
     */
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
        // Value serdes use record schemas from Schema Registry. isKey=false
        // because keys are handled separately by AvroStringSerde.
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(
                Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl),
                false);
        return serde;
    }
}
