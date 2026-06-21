package rotr.streams.topology2;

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
 * Topology 2 — Route Risk Enrichment (Part 2 §12).
 *
 * Source: game.orders.validated  (filter: ASSIGN_ROUTE, REDIRECT_UNIT,
 *                                 and only records where routeRiskScore is null,
 *                                 to prevent re-enrichment loops)
 * Sink  : game.orders.validated  (re-emit enriched V3 record)
 */
public final class RouteRiskApp {

    private static final Logger LOG = LoggerFactory.getLogger(RouteRiskApp.class);

    public static void main(String[] args) {
        // Same runtime pattern as Topology 1: environment first, compose-safe
        // defaults second.
        String bootstrap = env("KAFKA_BROKERS",       "kafka-1:29092,kafka-2:29093,kafka-3:29094");
        String schemaUrl = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081");
        String appId     = env("STREAMS_APP_ID",      "rotr-topology2-route-risk");
        String mapPath   = env("MAP_CONFIG_PATH",     "/app/config/map.conf");
        String stateDir  = env("STREAMS_STATE_DIR",   "/tmp/kafka-streams-t2");

        Properties props = streamsConfig(appId, bootstrap, schemaUrl, stateDir);
        MapData map = MapData.load(mapPath);

        StreamsBuilder builder = new StreamsBuilder();
        RouteRiskTopology.build(builder, schemaUrl, map);
        Topology topology = builder.build();
        LOG.info("Topology:\n{}", topology.describe());

        // This process stays alive while KafkaStreams owns its worker threads.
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
            LOG.info("Topology 2 started (appId={})", appId);
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.exit(1);
        }
    }

    private static Properties streamsConfig(String appId, String bootstrap, String schemaUrl, String stateDir) {
        // Re-emitting enriched records to the same topic is safe because the
        // topology filters out records whose routeRiskScore is already set.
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
        // Empty environment variables should not erase working defaults.
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }
}
