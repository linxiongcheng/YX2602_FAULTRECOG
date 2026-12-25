package com.hitachi.yx2602.heartbeat.tools.perf;

import com.hitachi.yx2602.heartbeat.*;

import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(60)
class HeartbeatPerfTest {
    private static final DateTimeFormatter CREATED_FORMAT = DateTimeFormatter.ofPattern("uuuu/M/d H:mm:ss", Locale.ROOT)
            .withZone(ZoneId.of("Asia/Shanghai"));

    @Test void perfDdlIsStrictlyIsolatedToDedicatedPerfTable() throws Exception {
        String ddl = HeartbeatPerfIgniteStore.perfDdl();
        assertTrue(ddl.contains("PUBLIC.HB_STATE_PERF_TEST"));
        assertTrue(ddl.contains("CACHE_NAME=HB_STATE_PERF_TEST,"));
        assertTrue(ddl.contains("VALUE_TYPE=HeartbeatPerfRowV4"));
        assertTrue(ddl.contains("KEY_TYPE=HeartbeatPerfKeyV2"));
        assertTrue(ddl.contains("IDX_HB_STATE_PERF_TEST_CREATEDDATE"));
        assertTrue(ddl.contains("IDX_HB_STATE_PERF_TEST_EID"));
        assertTrue(ddl.contains("IDX_HB_STATE_PERF_TEST_INTID"));
        assertFalse(Pattern.compile("\\bHB_STATE\\b").matcher(ddl).find());
        assertFalse(Pattern.compile("\\bHB_STATE_TEST\\b").matcher(ddl).find());
        assertFalse(ddl.contains("DROP TABLE"));
    }

    @Test void generatedPayloadsPassValidationAndSplitWithZeroErrorsForAllPortCounts() {
        HeartbeatValidator validator = new HeartbeatValidator(60000);
        HeartbeatSplitter splitter = new HeartbeatSplitter();
        long now = System.currentTimeMillis();
        long createdMs = ((now / 1000L) - 3600L) * 1000L;
        String createdText = CREATED_FORMAT.format(Instant.ofEpochMilli(createdMs));
        StringBuilder buf = new StringBuilder(1024);

        for (int ports = 1; ports <= 3; ports++) {
            String json = HeartbeatPerfDataGenerator.buildPayload(buf, 10_000_001L, ports, 7L, 42L, createdMs, createdText);
            RawHeartbeat raw = new RawHeartbeat(json.getBytes(StandardCharsets.UTF_8), null, "heartbeat3_test", 0, 1L, createdMs);
            HeartbeatValidator.Result validated = validator.validate(raw, now);
            assertNotNull(validated.valid, "ports=" + ports + " error=" + validated.errorCode);
            assertNull(validated.errorCode);
            assertEquals(createdMs, validated.valid.createdTimeMs);

            HeartbeatSplitter.Result split = splitter.split(validated.valid, now);
            assertTrue(split.errors.isEmpty(), "ports=" + ports + " errors=" + split.errors);
            assertEquals(ports, split.valid.size());
            assertEquals(3 - ports, split.emptyPorts);
            for (int i = 0; i < ports; i++) {
                ElevatorUpdate update = split.valid.get(i);
                assertEquals(ports, update.sourceElevatorCount);
                assertEquals(10_000_001L + 7L * ports + i, update.elevatorId);
                assertEquals(i + 1, update.port);
            }
        }
    }

    @Test void refusesProductionTopicsAndValidatesCliOptions() {
        for (String prod : new String[]{"heartbeat1", "heartbeat2", "heartbeat3"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> HeartbeatPerfDataGenerator.requireSafeTopic(prod, "errors-heartbeat3"));
        }
        assertThrows(IllegalArgumentException.class,
                () -> HeartbeatPerfDataGenerator.requireSafeTopic("errors-heartbeat3", "errors-heartbeat3"));
        assertDoesNotThrow(() -> HeartbeatPerfDataGenerator.requireSafeTopic("heartbeat3_test", "errors-heartbeat3"));

        HeartbeatPerfDataGenerator.Options gen = HeartbeatPerfDataGenerator.Options.parse(
                new String[]{"--topic", "heartbeat3_test", "--count", "5000", "--elevators", "300", "--ports", "3", "--threads", "4"});
        assertEquals("heartbeat3_test", gen.topic);
        assertEquals(5000L, gen.count);
        assertEquals(300, gen.elevators);
        assertEquals(3, gen.ports);
        assertEquals(4, gen.threads);
        assertThrows(IllegalArgumentException.class,
                () -> HeartbeatPerfDataGenerator.Options.parse(new String[]{"--ports", "4"}));

        HeartbeatPerfTestJob.Options defaultJob = HeartbeatPerfTestJob.Options.parse(
                new String[]{"--config", "config/perf-test.properties"});
        assertFalse(defaultJob.bounded);
        HeartbeatPerfTestJob.Options job = HeartbeatPerfTestJob.Options.parse(
                new String[]{"--config", "config/perf-test.properties", "--job-name", "perf1", "--bounded", "--keep-table"});
        assertEquals("perf1", job.jobName);
        assertTrue(job.bounded);
        assertTrue(job.keepTable);
        assertThrows(IllegalArgumentException.class, () -> HeartbeatPerfTestJob.Options.parse(new String[]{}));
    }

    @Test void producerPropertiesAreConsistentAndOrdered() {
        ReaderConfig config = ReaderConfig.from(ReaderConfigTest.properties(), key -> null);
        Properties props = HeartbeatPerfDataGenerator.producerProperties(config);
        assertEquals("false", props.getProperty("enable.idempotence"));
        assertEquals("1", props.getProperty("acks"));
        assertEquals("1", props.getProperty("max.in.flight.requests.per.connection"));
        assertEquals("lz4", props.getProperty("compression.type"));
    }

    @Test void topicCopierComputesExactQuotasPreservesOrderAndRefusesUnsafeTargets() {
        assertThrows(IllegalArgumentException.class,
                () -> HeartbeatPerfTopicCopier.requireSafeCopy("heartbeat3", "heartbeat3", "errors-heartbeat3"));
        assertThrows(IllegalArgumentException.class,
                () -> HeartbeatPerfTopicCopier.requireSafeCopy("heartbeat3", "heartbeat1", "errors-heartbeat3"));
        assertThrows(IllegalArgumentException.class,
                () -> HeartbeatPerfTopicCopier.requireSafeCopy("heartbeat3", "errors-heartbeat3", "errors-heartbeat3"));
        assertDoesNotThrow(() -> HeartbeatPerfTopicCopier.requireSafeCopy("heartbeat3", "heartbeat3_test", "errors-heartbeat3"));

        HeartbeatPerfTopicCopier.Options defaults = HeartbeatPerfTopicCopier.Options.parse(new String[]{});
        assertEquals("heartbeat3", defaults.fromTopic);
        assertEquals(10_000_000L, defaults.count);

        java.util.Map<org.apache.kafka.common.TopicPartition, Long> available = new java.util.LinkedHashMap<>();
        available.put(new org.apache.kafka.common.TopicPartition("heartbeat3", 0), 4_000_000L);
        available.put(new org.apache.kafka.common.TopicPartition("heartbeat3", 1), 6_000_000L);
        available.put(new org.apache.kafka.common.TopicPartition("heartbeat3", 2), 10_000_000L);
        java.util.Map<org.apache.kafka.common.TopicPartition, Long> quotas =
                HeartbeatPerfTopicCopier.computePartitionQuotas(available, 10_000_000L);
        assertEquals(10_000_000L, quotas.values().stream().mapToLong(Long::longValue).sum());
        assertEquals(2_000_000L, quotas.get(new org.apache.kafka.common.TopicPartition("heartbeat3", 0)));
        assertEquals(3_000_000L, quotas.get(new org.apache.kafka.common.TopicPartition("heartbeat3", 1)));
        assertEquals(5_000_000L, quotas.get(new org.apache.kafka.common.TopicPartition("heartbeat3", 2)));

        // When source has fewer messages than requested, copies all available without hanging.
        java.util.Map<org.apache.kafka.common.TopicPartition, Long> capped =
                HeartbeatPerfTopicCopier.computePartitionQuotas(available, 50_000_000L);
        assertEquals(20_000_000L, capped.values().stream().mapToLong(Long::longValue).sum());

        // Same elevator EId1 routes deterministically to the same target partition when expanding partitions.
        byte[] sampleA = "{\"CreatedDate\":\"2026/12/25 10:00:00\",\"EId1\":123456,\"Floor1\":5}".getBytes(StandardCharsets.UTF_8);
        byte[] sampleB = "{\"CreatedDate\":\"2026/12/25 10:00:30\",\"EId1\":\"123456\",\"Floor1\":6}".getBytes(StandardCharsets.UTF_8);
        assertEquals(123456L, HeartbeatPerfTopicCopier.extractFirstEid(sampleA));
        assertEquals(123456L, HeartbeatPerfTopicCopier.extractFirstEid(sampleB));
        int p1 = HeartbeatPerfTopicCopier.targetPartition(0, 6, 12, null, sampleA);
        int p2 = HeartbeatPerfTopicCopier.targetPartition(0, 6, 12, null, sampleB);
        assertEquals(p1, p2);
        assertTrue(p1 >= 0 && p1 < 12);

        // Consumer properties are strictly read-only without auto-commit or consumer group.
        ReaderConfig cfg = ReaderConfig.from(ReaderConfigTest.properties(), key -> null);
        Properties cp = HeartbeatPerfTopicCopier.consumerProperties(cfg);
        assertEquals("false", cp.getProperty("enable.auto.commit"));
        assertEquals("none", cp.getProperty("auto.offset.reset"));
        assertNull(cp.getProperty("group.id"));
    }

    @Test void perfTestConfigFileLoadsCleanlyAndUsesSafeTestTopic() throws Exception {
        ReaderConfig config = ReaderConfig.load(java.nio.file.Paths.get("config/perf-test.properties"));
        assertEquals(Collections.singletonList("heartbeat3_test"), config.inputTopics);
        assertEquals("errors-heartbeat3", config.errorTopic);
        assertEquals("heartbeat3-perf-test", config.groupId);
        assertEquals("yx2602-heartbeat3-perf-test", config.jobName);
        assertDoesNotThrow(() -> HeartbeatPerfDataGenerator.requireSafeTopic(config.inputTopics.get(0), config.errorTopic));
        org.apache.flink.streaming.api.environment.StreamExecutionEnvironment env =
                org.apache.flink.streaming.api.environment.StreamExecutionEnvironment.getExecutionEnvironment();
        HeartbeatPerfTestJob.configureEnvironment(env, config);
        assertFalse(env.getCheckpointConfig().isCheckpointingEnabled());
        assertEquals(config.parallelism, env.getParallelism());
        Properties perfConsumer = HeartbeatPerfTestJob.perfConsumerProperties(config);
        assertEquals("false", perfConsumer.getProperty("commit.offsets.on.checkpoint"));
        assertEquals("true", perfConsumer.getProperty("enable.auto.commit"));
        assertEquals("5000", perfConsumer.getProperty("auto.commit.interval.ms"));
        assertEquals("false", config.consumerProperties().getProperty("enable.auto.commit"));
    }

    @Test void perfStoreWritesIsolatedTableAndCountsKafkaMessagesAccuratelyWithoutTouchingProduction(@TempDir Path workDir) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        TcpDiscoverySpi discovery = new TcpDiscoverySpi().setLocalAddress("127.0.0.1")
                .setIpFinder(new TcpDiscoveryVmIpFinder(true).setAddresses(Collections.singletonList("127.0.0.1:47500..47519")));
        IgniteConfiguration serverConfig = new IgniteConfiguration()
                .setIgniteInstanceName("perf-test-" + UUID.randomUUID())
                .setWorkDirectory(workDir.toString())
                .setLocalHost("127.0.0.1")
                .setDiscoverySpi(discovery)
                .setClientConnectorConfiguration(new ClientConnectorConfiguration().setHost("127.0.0.1").setPort(port));
        try (Ignite ignoredServer = Ignition.start(serverConfig)) {
            Properties props = ReaderConfigTest.properties();
            props.setProperty("ignite.addresses", "127.0.0.1:" + port);
            props.setProperty("max.records", "10");
            IgniteConfig igniteConfig = ReaderConfig.from(props, key -> null).ignite;

            // Create and populate production HB_STATE first to verify it is never touched.
            try (IgniteHeartbeatStore prod = new IgniteHeartbeatStore(igniteConfig)) {
                assertEquals(1, prod.write(Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(IgniteStoreTest.update(999, 1000L, 1)))));
            }

            HeartbeatPerfIgniteStore.prepareAndClear(igniteConfig, true);
            assertEquals(0L, HeartbeatPerfIgniteStore.rowCount(igniteConfig));

            HeartbeatValidator validator = new HeartbeatValidator(60000);
            HeartbeatSplitter splitter = new HeartbeatSplitter();
            long now = System.currentTimeMillis();
            long t1 = ((now / 1000L) - 3600L) * 1000L;
            String json = HeartbeatPerfDataGenerator.buildPayload(new StringBuilder(1024),
                    10_000_001L, 3, 0L, 0L, t1, CREATED_FORMAT.format(Instant.ofEpochMilli(t1)));
            RawHeartbeat raw = new RawHeartbeat(json.getBytes(StandardCharsets.UTF_8), null, "heartbeat3_test", 0, 0L, t1);
            HeartbeatSplitter.Result split = splitter.split(validator.validate(raw, now).valid, now);
            List<IgniteHeartbeatStore.Row> rows = new ArrayList<>();
            for (ElevatorUpdate update : split.valid) rows.add(IgniteHeartbeatStore.Row.copyOf(update));

            try (HeartbeatPerfIgniteStore perfStore = new HeartbeatPerfIgniteStore(igniteConfig)) {
                AsyncHeartbeatWriter.WriteResult first = perfStore.writeBatch(rows);
                assertEquals(3, first.acceptedRows);
                assertEquals(6L, first.acceptedMessageSixths); // 3 elevators from 1 Kafka message = 6/6 = 1.0 Kafka message
                // Re-writing same timestamp must be skipped cleanly.
                AsyncHeartbeatWriter.WriteResult duplicate = perfStore.writeBatch(rows);
                assertEquals(0, duplicate.acceptedRows);
                assertEquals(0L, duplicate.acceptedMessageSixths);
            }
            // 3 elevators * (1 latest + 1 history) = 6 rows in HB_STATE_PERF_TEST.
            assertEquals(6L, HeartbeatPerfIgniteStore.rowCount(igniteConfig));

            // Clearing perf table leaves production HB_STATE intact.
            HeartbeatPerfIgniteStore.prepareAndClear(igniteConfig, true);
            assertEquals(0L, HeartbeatPerfIgniteStore.rowCount(igniteConfig));
            try (IgniteClient verifyClient = Ignition.startClient(new ClientConfiguration().setAddresses("127.0.0.1:" + port));
                 org.apache.ignite.cache.query.FieldsQueryCursor<List<?>> cursor = verifyClient.query(
                         new SqlFieldsQuery("SELECT COUNT(*) FROM PUBLIC.HB_STATE WHERE EID=999").setSchema("PUBLIC"))) {
                assertEquals(2L, ((Number) cursor.getAll().get(0).get(0)).longValue());
            }
        }
    }
}
