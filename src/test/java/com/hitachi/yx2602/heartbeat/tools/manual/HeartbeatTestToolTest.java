package com.hitachi.yx2602.heartbeat.tools.manual;

import com.hitachi.yx2602.heartbeat.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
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

    @Test void preservesOriginalBytesAndSourceAndStoresSharedMessagesOnlyOnce() throws Exception {
        Path file = directory.resolve("data.txt");
        ReaderConfig config = config();
        long original = System.currentTimeMillis() - 60000;
        byte[][] expected = new byte[10][];
        byte[] key = {0, -1, 42};
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(file, config, 2)) {
            for (int i = 9; i >= 0; i--) {
                String json = " \r\n  " + payload(original + i * 1000, 11, i).replace("}",
                        ", \"EId2\" : 22, \"Floor2\":8,\"extra\":\"保持原样\",\"unknown\":1.20e+02}") + "\t ";
                expected[i] = json.getBytes(StandardCharsets.UTF_8);
                RawHeartbeat record = new RawHeartbeat(expected[i], key, "heartbeat3", 2, i, original);
                sampler.add(record);
                sampler.add(record);
            }
            assertTrue(sampler.complete());
            assertEquals(2, sampler.chosen.size());
            assertEquals(10, sampler.finish());
        }
        HeartbeatTestTool.ValidatedSample sample = HeartbeatTestTool.validateFile(file, config, 2);
        assertEquals(10, sample.portsBySource.size());
        ByteArrayOutputStream expectedFile = new ByteArrayOutputStream();
        for (byte[] message : expected) {
            expectedFile.write(message);
            expectedFile.write('\n');
        }
        assertArrayEquals(expectedFile.toByteArray(), Files.readAllBytes(file));
        int[] count = {0};
        assertEquals(sample.checksum, HeartbeatTestTool.scanSample(file, (raw, ports) -> {
            int i = count[0]++;
            assertArrayEquals(expected[i], raw.value);
            assertArrayEquals(key, raw.key);
            assertEquals("heartbeat3", raw.topic);
            assertEquals(2, raw.partition);
            assertEquals(i, raw.offset);
            assertEquals(original, raw.kafkaTimestampMs);
            assertEquals(3, ports);
        }));
        assertEquals(10, count[0]);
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
        assertTrue(Files.readString(file).contains("\"EId1\":1"));
        assertTrue(Files.readString(file).contains("\"Speed1\":\"bad\""));
        HeartbeatTestTool.scanSample(file, (raw, ports) -> {
            assertEquals(2, ports);
            HeartbeatValidator.Result validated = new HeartbeatValidator(60000).validate(raw, System.currentTimeMillis());
            HeartbeatSplitter.Result split = new HeartbeatSplitter().split(validated.valid, System.currentTimeMillis());
            assertEquals(2L, split.valid.get(0).elevatorId);
            assertTrue(split.errors.get(0).contains("Speed1"));
        });
    }

    @Test void incompleteSamplingNeverPublishesAndExistingFilesAreNotOverwritten() throws Exception {
        Path file = directory.resolve("data.txt");
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(file, config(), 1)) {
            assertThrows(java.io.IOException.class, sampler::finish);
            assertFalse(Files.exists(file));
            assertFalse(Files.exists(HeartbeatTestTool.indexPath(file)));
        }
        Files.writeString(file, "keep me");
        assertThrows(java.io.IOException.class, () -> new HeartbeatTestTool.Sampler(file, config(), 1));
        assertEquals("keep me", Files.readString(file));
    }

    @Test void refusesDuplicateNonIncreasingCountsAndMalformedFileBeforeImport() throws Exception {
        Path file = directory.resolve("bad.txt"); long time = System.currentTimeMillis() - 100000;
        writeSample(file, payload(time, 1, 1), payload(time, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        writeSample(file, payload(time, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        writeSample(file, "not json");
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        Files.writeString(file, "x");
        assertThrows(IllegalArgumentException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
        Files.delete(HeartbeatTestTool.indexPath(file));
        assertThrows(IOException.class, () -> HeartbeatTestTool.validateFile(file, config(), 1));
    }

    static void writeSample(Path file, String... messages) throws IOException {
        try (java.io.OutputStream data = Files.newOutputStream(file);
             java.io.BufferedWriter index = Files.newBufferedWriter(HeartbeatTestTool.indexPath(file))) {
            HeartbeatTestTool.writeIndexHeader(index);
            for (int i = 0; i < messages.length; i++) {
                byte[] value = messages[i].getBytes(StandardCharsets.UTF_8);
                data.write(value);
                data.write('\n');
                HeartbeatTestTool.writeIndexEntry(index, new RawHeartbeat(value, null, "heartbeat3", 0, i, 0), 1);
            }
        }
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

    @Test void lockRecoveryRequiresAMatchingTerminalYarnApplication() {
        String id = "application_1773724019951_534520";
        assertEquals(id, HeartbeatTestIgniteStore.Lease.yarnApplication("container_e64_1773724019951_534520_01_000001"));
        assertEquals(id, HeartbeatTestIgniteStore.Lease.yarnApplication("container_1773724019951_534520_01_000001"));
        assertNull(HeartbeatTestIgniteStore.Lease.yarnApplication("application_1773724019951_534520"));
        String header = "Application Report :\n\tApplication-Id : " + id + "\n\tState : ";
        assertTrue(HeartbeatTestIgniteStore.Lease.yarnFinished(id, header + "FINISHED\n\tFinal-State : SUCCEEDED"));
        assertTrue(HeartbeatTestIgniteStore.Lease.yarnFinished(id, header + "FAILED"));
        assertTrue(HeartbeatTestIgniteStore.Lease.yarnFinished(id, header + "KILLED"));
        assertFalse(HeartbeatTestIgniteStore.Lease.yarnFinished(id, header + "RUNNING\n\tFinal-State : FAILED"));
        assertFalse(HeartbeatTestIgniteStore.Lease.yarnFinished("application_1773724019951_534521", header + "FINISHED"));
        assertFalse(HeartbeatTestIgniteStore.Lease.yarnFinished(id, "State : FINISHED"));
        assertFalse(HeartbeatTestIgniteStore.Lease.hasExited("advance-time:legacy-nonce"));
        assertFalse(HeartbeatTestIgniteStore.Lease.hasExited("advance-time:local:another-machine:123:nonce"));
        assertFalse(HeartbeatTestIgniteStore.Lease.hasExited(HeartbeatTestIgniteStore.Lease.newToken("advance-time")));
    }

    @Test void skipsExpiredCreatedDateMessagesDuringSampling() throws Exception {
        Path file = directory.resolve("fresh-only.txt");
        ReaderConfig config = config();
        long now = System.currentTimeMillis();
        long expiredTime = now - config.parserMaxAgeMs - 60000;
        long freshTime = now - 60000;
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(file, config, 1)) {
            for (int i = 0; i < 10; i++) {
                String oldJson = payload(expiredTime + i * 1000, 99, i);
                sampler.add(new RawHeartbeat(oldJson.getBytes(StandardCharsets.UTF_8), null, "heartbeat3", 0, i, now), now);
            }
            assertFalse(sampler.complete());
            assertEquals(10, sampler.expired);
            assertEquals(0, sampler.chosen.size());
            assertEquals(0, sampler.pending.size());
            for (int i = 0; i < 10; i++) {
                String freshJson = payload(freshTime + i * 1000, 88, i);
                sampler.add(new RawHeartbeat(freshJson.getBytes(StandardCharsets.UTF_8), null, "heartbeat3", 0, 10 + i, now), now);
            }
            assertTrue(sampler.complete());
            assertTrue(sampler.chosen.containsKey(88L));
            assertFalse(sampler.chosen.containsKey(99L));
            assertEquals(10, sampler.finish());
        }
    }

    @Test void samplingSeeksAllTopicsToCurrentEndWithoutUsingOriginalGroup() {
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
            boolean offsetsForTimesCalled;
            Consumer() { super(org.apache.kafka.clients.consumer.OffsetResetStrategy.NONE); }
            @Override public java.util.Map<org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp>
                    offsetsForTimes(java.util.Map<org.apache.kafka.common.TopicPartition, Long> times) {
                offsetsForTimesCalled = true;
                return super.offsetsForTimes(times);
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
            assertFalse(consumer.offsetsForTimesCalled);
            assertEquals(100, consumer.position(new org.apache.kafka.common.TopicPartition("heartbeat1", 0)));
            assertEquals(100, consumer.position(new org.apache.kafka.common.TopicPartition("heartbeat2", 0)));
            assertEquals(100, consumer.position(new org.apache.kafka.common.TopicPartition("heartbeat3", 0)));
        }
    }
}
