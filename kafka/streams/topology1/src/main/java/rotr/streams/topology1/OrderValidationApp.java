package rotr.streams.topology1;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Topology 1 — Order Validation (Part 2 §11).
 *
 * Source: game.orders.raw
 * Sinks : game.orders.validated (valid)  /  game.dlq (invalid)
 *
 * Wiring: {@link OrderValidationTopology} builds the topology, KTables and
 * the 8 validation rules. This class only owns lifecycle and configuration.
 */
public final class OrderValidationApp {

    private static final Logger LOG = LoggerFactory.getLogger(OrderValidationApp.class);

    public static void main(String[] args) {
        // Docker injects these values per service. Defaults keep the app usable
        // inside the compose network without extra local configuration.
        String bootstrap = env("KAFKA_BROKERS",          "kafka-1:29092,kafka-2:29093,kafka-3:29094");
        String schemaUrl = env("SCHEMA_REGISTRY_URL",    "http://schema-registry:8081");
        String appId     = env("STREAMS_APP_ID",         "rotr-topology1-order-validation");
        String mapPath   = env("MAP_CONFIG_PATH",        "/app/config/map.conf");
        String stateDir  = env("STREAMS_STATE_DIR",      "/tmp/kafka-streams");

        Properties props = streamsConfig(appId, bootstrap, schemaUrl, stateDir);
        MapData map = MapData.load(mapPath);

        StreamsBuilder builder = new StreamsBuilder();
        OrderValidationTopology.build(builder, schemaUrl, map);
        Topology topology = builder.build();
        LOG.info("Topology:\n{}", topology.describe());

        // KafkaStreams owns the stream threads; the latch simply keeps this
        // container process alive until Docker sends a shutdown signal.
        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch latch = new CountDownLatch(1);

        streams.setUncaughtExceptionHandler(ex -> {
            LOG.error("Streams uncaught exception", ex);
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
                    .StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutdown hook: closing streams");
            streams.close();
            latch.countDown();
        }, "streams-shutdown-hook"));

        try {
            streams.start();
            LOG.info("Topology 1 started (appId={})", appId);
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.exit(1);
        }
    }

    private static Properties streamsConfig(String appId, String bootstrap, String schemaUrl, String stateDir) {
        // EXACTLY_ONCE_V2 keeps validation output and state-store commits in
        // the same transactional boundary.
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);
        p.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, GenericAvroSerde.class);
        p.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaUrl);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return p;
    }

    private static String env(String key, String def) {
        // Treat blank env vars the same as missing ones; this makes compose
        // overrides less fragile.
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }
}
