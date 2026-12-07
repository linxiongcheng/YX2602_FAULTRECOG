package com.hitachi.yx2602.heartbeat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatTestToolTest {
    @TempDir Path directory;
    static final DateTimeFormatter DATE = DateTimeFormatter.ofPattern("uuuu/M/d H:mm:ss.SSS").withZone(ZoneId.of("Asia/Shanghai"));

    static ReaderConfig config() {
        Properties properties = ReaderConfigTest.properties();
        properties.setProperty("monitor.log.interval.ms", "0");
        return ReaderConfig.from(properties, key -> null);
    }

    static String payload(long time, long id, int floor) {
        return "{\"CreatedDate\":\"" + DATE.format(Instant.ofEpochMilli(time)) + "\",\"EId1\":" + id
                + ",\"Floor1\":" + floor + ",\"Code\":\"000123\",\"UpdatedDate\":\"2026/1/1 0:00:00\"}";
    }

    @Test void collectsUniqueTimesSortsEachElevatorAndPreservesFieldsAndSource() throws Exception {
        Path file = directory.resolve("data.txt");
        ReaderConfig config = config();
        long original = System.currentTimeMillis() - 1200000;
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(file, config, 2)) {
            for (int i = 9; i >= 0; i--) {
                String json = payload(original + i * 1000, 11, i).replace("}",
                        ",\"EId2\":22,\"Floor2\":8,\"extra\":\"保持原样\"}");
                RawHeartbeat record = new RawHeartbeat(json.getBytes(StandardCharsets.UTF_8), null, "heartbeat3", 2, i, original);
                sampler.add(record);
                sampler.add(record);
            }
            assertTrue(sampler.complete());
            assertEquals(2, sampler.chosen.size());
            sampler.finish();
        }
        assertNotNull(HeartbeatTestTool.validateFile(file, config, 2));
        List<String> lines = Files.readAllLines(file);
        assertEquals(20, lines.size());
        ObjectMapper json = new ObjectMapper();
        HeartbeatSplitter splitter = new HeartbeatSplitter();
        for (int i = 0; i < lines.size(); i++) {
            JsonNode root = json.readTree(lines.get(i));
            assertEquals("保持原样", root.get("extra").asText());
            assertEquals("000123", root.get("Code").asText());
            RawHeartbeat raw = HeartbeatTestTool.record(lines.get(i), i + 1);
            assertEquals("heartbeat3", raw.topic); assertEquals(2, raw.partition);
            HeartbeatValidator.Result validated = new HeartbeatValidator(60000).validate(raw, System.currentTimeMillis());
            HeartbeatSplitter.Result split = splitter.split(validated.valid, System.currentTimeMillis());
            assertEquals(1, split.valid.size());
            assertTrue(split.errors.isEmpty());
            assertEquals(original + (i % 10) * 1000, split.valid.get(0).createdTimeMs);
        }
        try (java.util.stream.Stream<Path> files = Files.list(directory)) {
            assertFalse(files.anyMatch(path -> path.toString().endsWith(".part")));
        }
    }

    @Test void canChooseValidPortEvenWhenAnotherPortIsInvalid() throws Exception {
        Path file = directory.resolve("port-two.txt"); long now = System.currentTimeMillis() - 100000;
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(file, config(), 1)) {
            for (int i = 0; i < 10; i++) {
                String json = payload(now + i * 1000, 1, i).replace("}", ",\"Speed1\":\"bad\",\"EId2\":2,\"Floor2\":8}");
                sampler.add(new RawHeartbeat(json.getBytes(StandardCharsets.UTF_8), null, "heartbeat2", 0, i, now));
            }
            sampler.finish();
        }
        assertNotNull(HeartbeatTestTool.validateFile(file, config(), 1));
        assertTrue(Files.readString(file).contains("\"EId1\":0"));
    }

    @Test void incompleteSamplingNeverPublishesAndExistingFilesAreNotOverwritten() throws Exception {
        Path file = directory.resolve("data.txt");
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(file, config(), 1)) {
            assertThrows(java.io.IOException.class, sampler::finish);
            assertFalse(Files.exists(file));
        }
        Files.writeString(file, "keep me");
        assertThrows(java.io.IOException.class, () -> new HeartbeatTestTool.Sampler(file, config(), 1));
        assertEquals("keep me", Files.readString(file));
    }

    @Test void refusesDuplicateNonIncreasingCountsAndMalformedFileBeforeImport() throws Exception {
        Path file = directory.resolve("bad.txt"); long time = System.currentTimeMillis() - 100000;
        Files.writeString(file, payload(time, 1, 1) + "\n" + payload(time, 1, 2) + "\n");
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        Files.writeString(file, payload(time, 1, 1) + "\n");
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        Files.writeString(file, "not json\n");
        assertThrows(java.io.IOException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        Files.writeString(file, "\n");
        assertThrows(java.io.IOException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
    }

    @Test void testDdlContainsOnlyDedicatedTablesTypesAndIndexes() throws Exception {
        String ddl = HeartbeatTestIgniteStore.testDdl();
        assertTrue(ddl.contains("PUBLIC.HB_STATE_TEST"));
        assertTrue(ddl.contains("CACHE_NAME=HB_STATE_TEST,"));
        assertTrue(ddl.contains("VALUE_TYPE=HeartbeatTestRowV4"));
        assertTrue(ddl.contains("KEY_TYPE=HeartbeatTestKeyV2"));
        assertTrue(ddl.contains("IDX_HB_STATE_TEST_CREATEDDATE"));
        assertFalse(java.util.regex.Pattern.compile("\\bHB_STATE\\b").matcher(ddl).find());
        assertFalse(ddl.contains("DROP TABLE"));
    }

    @Test void acceptsOnlyTestModesAndRequiresExplicitUnlockConfirmation() {
        assertEquals("heartbeat1,heartbeat2", HeartbeatTestTool.Options.parse(
                new String[]{"sample", "--topics", "heartbeat1,heartbeat2"}).topics);
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.Options.parse(new String[]{"advance-time", "--table", "HB_STATE"}));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.Options.parse(new String[]{"advance-time", "--topics", "heartbeat3"}));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.Options.parse(new String[]{"sample", "--output"}));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.Options.parse(new String[]{"sample", "--confirm-stopped"}));
        assertTrue(HeartbeatTestTool.Options.parse(new String[]{"release-lock", "--confirm-stopped"}).confirmStopped);
        assertThrows(IllegalArgumentException.class, () -> HeartbeatFileTestJob.Options.parse(new String[]{"--config", "x"}));
    }

    @Test void samplingSeeksAllTopicsToThirtyMinutesAgoOrCurrentEndWithoutUsingOriginalGroup() {
        Properties properties = ReaderConfigTest.properties();
        properties.setProperty("kafka.input.topic", "heartbeat1,heartbeat2,heartbeat3");
        ReaderConfig config = ReaderConfig.from(properties, key -> null);
        Properties client = HeartbeatTestTool.samplingProperties(config);
        assertEquals("false", client.getProperty("enable.auto.commit"));
        assertEquals("none", client.getProperty("auto.offset.reset"));
        assertEquals("heartbeat-test-sampler", client.getProperty("group.id"));
        assertNotEquals(config.groupId, client.getProperty("group.id"));
        assertEquals(client.getProperty("group.id"), HeartbeatTestTool.samplingProperties(config).getProperty("group.id"));
        class Consumer extends org.apache.kafka.clients.consumer.MockConsumer<byte[], byte[]> {
            java.util.Map<org.apache.kafka.common.TopicPartition, Long> requested;
            Consumer() { super(org.apache.kafka.clients.consumer.OffsetResetStrategy.NONE); }
            @Override public java.util.Map<org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp>
                    offsetsForTimes(java.util.Map<org.apache.kafka.common.TopicPartition, Long> times) {
                requested = times;
                java.util.Map<org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp> result = new java.util.HashMap<>();
                times.forEach((partition, time) -> result.put(partition, partition.topic().equals("heartbeat3")
                        ? null : new org.apache.kafka.clients.consumer.OffsetAndTimestamp(42, time)));
                return result;
            }
        }
        try (Consumer consumer = new Consumer()) {
            java.util.Map<org.apache.kafka.common.TopicPartition, Long> ends = new java.util.HashMap<>();
            for (String topic : config.inputTopics) {
                consumer.updatePartitions(topic, java.util.Collections.singletonList(new org.apache.kafka.common.PartitionInfo(
                        topic, 0, null, new org.apache.kafka.common.Node[0], new org.apache.kafka.common.Node[0])));
                ends.put(new org.apache.kafka.common.TopicPartition(topic, 0), 100L);
            }
            consumer.updateEndOffsets(ends);
            long now = System.currentTimeMillis();
            HeartbeatTestTool.initializeSampling(consumer, config, now);
            assertEquals(3, consumer.assignment().size());
            assertEquals(3, consumer.requested.size());
            assertTrue(consumer.requested.values().stream().allMatch(time -> time == now - 1800000));
            assertEquals(42, consumer.position(new org.apache.kafka.common.TopicPartition("heartbeat1", 0)));
            assertEquals(42, consumer.position(new org.apache.kafka.common.TopicPartition("heartbeat2", 0)));
            assertEquals(100, consumer.position(new org.apache.kafka.common.TopicPartition("heartbeat3", 0)));
        }
    }
}
