package com.hitachi.yx2602.heartbeat;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Manually invoked test tools. All Ignite writes are confined to the fixed test-store implementation. */
public final class HeartbeatTestTool {
    static final int ELEVATORS = 1000, PER_ELEVATOR = 10;
    static final String ROOT = "/home/xiong/projects/YX2602_FAULTRECOG";

    private HeartbeatTestTool() { }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        ReaderConfig config = ReaderConfig.load(options.config, options.topics);
        switch (options.mode) {
            case "sample": sample(config, options.output); break;
            case "advance-time": advance(config); break;
            case "release-lock":
                if (!options.confirmStopped) throw new IllegalArgumentException("先确认测试程序全部停止，再传--confirm-stopped释放遗留锁");
                HeartbeatTestIgniteStore.releaseStaleLock(config.ignite);
                System.out.println("已释放测试专用锁；未清空测试表。");
                break;
            default: throw new IllegalArgumentException("Unknown test mode");
        }
    }

    private static void sample(ReaderConfig config, Path output) throws Exception {
        try (Sampler sampler = new Sampler(output, config, ELEVATORS);
             KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(samplingProperties(config))) {
            initializeSampling(consumer, config, System.currentTimeMillis());
            System.out.println("从Kafka时间戳最近30分钟开始，只读采样 " + config.inputTopics + "；不足时继续等待实时消息，不提交任何消费位点。");
            long nextProgress = System.currentTimeMillis();
            while (!Thread.currentThread().isInterrupted() && !sampler.complete()) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
                    sampler.add(new RawHeartbeat(record.value(), record.key(), record.topic(), record.partition(), record.offset(), record.timestamp()));
                    if (sampler.complete()) break;
                }
                if (System.currentTimeMillis() >= nextProgress) {
                    System.out.println("已凑齐电梯=" + sampler.chosen.size() + "/" + ELEVATORS
                            + "，候选=" + sampler.pending.size() + "，读取原始消息=" + sampler.scanned);
                    nextProgress = System.currentTimeMillis() + 10000;
                }
            }
            if (!sampler.complete()) throw new InterruptedException("采样未完成，不生成不完整data.txt");
            int messages = sampler.finish();
            System.out.println("采样完成: " + output.toAbsolutePath() + "，原始Kafka消息=" + messages
                    + "，1000台梯、每台10条，共10000条单梯心跳。索引: " + HeartbeatSampleFile.indexPath(output));
        }
    }

    static Properties samplingProperties(ReaderConfig config) {
        Properties properties = config.connectionProperties();
        properties.setProperty("bootstrap.servers", config.bootstrapServers);
        properties.setProperty("group.id", "heartbeat-test-sampler");
        properties.setProperty("key.deserializer", ByteArrayDeserializer.class.getName());
        properties.setProperty("value.deserializer", ByteArrayDeserializer.class.getName());
        properties.setProperty("enable.auto.commit", "false");
        properties.setProperty("allow.auto.create.topics", "false");
        properties.setProperty("auto.offset.reset", "none");
        return properties;
    }

    static void initializeSampling(org.apache.kafka.clients.consumer.Consumer<byte[], byte[]> consumer,
                                   ReaderConfig config, long now) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String topic : config.inputTopics) {
            List<PartitionInfo> information = consumer.partitionsFor(topic);
            if (information == null || information.isEmpty()) throw new IllegalStateException("输入Topic没有可读分区: " + topic);
            information.forEach(partition -> partitions.add(new TopicPartition(topic, partition.partition())));
        }
        consumer.assign(partitions);
        Map<TopicPartition, Long> request = new HashMap<>();
        partitions.forEach(partition -> request.put(partition, now - Duration.ofMinutes(30).toMillis()));
        Map<TopicPartition, OffsetAndTimestamp> starts = consumer.offsetsForTimes(request);
        Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
        for (TopicPartition partition : partitions) {
            OffsetAndTimestamp offset = starts.get(partition);
            consumer.seek(partition, offset == null ? ends.get(partition) : offset.offset());
        }
    }

    private static void advance(ReaderConfig config) throws Exception {
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "advance-time");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            store.validate();
            store.verifyCount(ELEVATORS);
            System.out.println("只更新PUBLIC.HB_STATE_TEST，每30秒同时增加CreatedDate和CREATED_TIME_MS，其他字段不变。");
            long next = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (!Thread.currentThread().isInterrupted()) {
                long remaining = next - System.nanoTime();
                if (remaining > 0) java.util.concurrent.TimeUnit.NANOSECONDS.sleep(remaining);
                long changed = store.advanceTime();
                if (changed != (long) ELEVATORS * (PER_ELEVATOR + 1)) {
                    throw new IllegalStateException("测试表记录丢失或变化，已停止更新时间: " + changed);
                }
                System.out.println(ZonedDateTime.now(ZoneId.of("Asia/Shanghai")) + " test_rows_advanced=" + changed + " increment_seconds=30");
                next += Duration.ofSeconds(30).toNanos();
            }
        }
    }

    static final class ValidatedSample {
        final String checksum;
        final Map<String, Integer> portsBySource;

        ValidatedSample(String checksum, Map<String, Integer> portsBySource) {
            this.checksum = checksum;
            this.portsBySource = portsBySource;
        }
    }

    static ValidatedSample validateFile(Path path, ReaderConfig config, int expectedElevators) throws IOException {
        HeartbeatValidator validator = new HeartbeatValidator(config.futureSkewMs);
        HeartbeatSplitter splitter = new HeartbeatSplitter();
        Map<Long, long[]> counts = new HashMap<>();
        Map<String, Integer> portsBySource = new HashMap<>();
        String hash = HeartbeatSampleFile.scan(path, (raw, ports) -> {
            String source = HeartbeatSampleFile.sourceId(raw.topic, raw.partition, raw.offset);
            if (portsBySource.putIfAbsent(source, ports) != null) {
                throw new IllegalArgumentException("重复的Kafka消息: " + source);
            }
            long now = System.currentTimeMillis();
            HeartbeatValidator.Result valid = validator.validate(raw, now);
            if (valid.valid == null) throw new IllegalArgumentException("文件存在读取校验错误: " + valid.errorCode + "，来源=" + source);
            HeartbeatSplitter.Result split = splitter.split(valid.valid, now);
            int found = 0;
            for (ElevatorUpdate update : split.valid) {
                int port = HeartbeatSampleFile.portBit(update.port);
                if ((ports & port) == 0) continue;
                found |= port;
                long[] state = counts.computeIfAbsent(update.elevatorId, ignored -> new long[2]);
                if (state[0] > 0 && update.createdTimeMs <= state[1]) {
                    throw new IllegalArgumentException("同梯CreatedDate必须严格递增: " + update.elevatorId);
                }
                state[0]++;
                state[1] = update.createdTimeMs;
                if (state[0] > PER_ELEVATOR || counts.size() > expectedElevators) {
                    throw new IllegalArgumentException("测试数据数量超出要求");
                }
            }
            if (found != ports) throw new IllegalArgumentException("采样索引指向无效端口，来源=" + source);
        });
        if (counts.size() != expectedElevators || counts.values().stream().anyMatch(state -> state[0] != PER_ELEVATOR)) {
            throw new IllegalArgumentException("必须恰好" + expectedElevators + "台梯，每台" + PER_ELEVATOR + "条；实际梯数=" + counts.size());
        }
        return new ValidatedSample(hash, portsBySource);
    }

    static final class Candidate {
        final long[] times = new long[PER_ELEVATOR], positions = new long[PER_ELEVATOR];
        final int[] ports = new int[PER_ELEVATOR];
        int count;
        boolean contains(long time) { for (int i = 0; i < count; i++) if (times[i] == time) return true; return false; }
    }

    private static final class SelectedMessage {
        final long position, createdTime;
        int ports;

        SelectedMessage(long position, long createdTime) {
            this.position = position;
            this.createdTime = createdTime;
        }
    }

    /** Candidate messages are spooled to disk and can be selected by several elevator windows. */
    static final class Sampler implements AutoCloseable {
        final Map<Long, Candidate> pending = new HashMap<>();
        final Map<Long, Candidate> chosen = new LinkedHashMap<>();
        final Path output, spoolPath;
        final RandomAccessFile spool;
        final int required;
        final HeartbeatValidator validator;
        final HeartbeatSplitter splitter = new HeartbeatSplitter();
        long scanned;

        Sampler(Path output, ReaderConfig config, int required) throws IOException {
            this.output = output.toAbsolutePath(); this.required = required;
            if (Files.exists(this.output) || Files.exists(HeartbeatSampleFile.indexPath(this.output))) {
                throw new IOException("输出文件或索引已存在，拒绝覆盖: " + output);
            }
            Files.createDirectories(this.output.getParent());
            spoolPath = Files.createTempFile(this.output.getParent(), ".heartbeat-sample-", ".part");
            spool = new RandomAccessFile(spoolPath.toFile(), "rw");
            validator = new HeartbeatValidator(config.futureSkewMs);
        }

        boolean complete() { return chosen.size() == required; }

        void add(RawHeartbeat raw) throws IOException {
            if (complete()) return;
            scanned++;
            long now = System.currentTimeMillis();
            HeartbeatValidator.Result valid = validator.validate(raw, now);
            if (valid.valid == null) return;
            HeartbeatSplitter.Result split = splitter.split(valid.valid, now);
            long position = -1;
            for (ElevatorUpdate update : split.valid) {
                if (chosen.containsKey(update.elevatorId)) continue;
                Candidate candidate = pending.computeIfAbsent(update.elevatorId, ignored -> new Candidate());
                if (candidate.contains(update.createdTimeMs)) continue;
                if (position < 0) position = spoolMessage(raw);
                candidate.times[candidate.count] = update.createdTimeMs;
                candidate.ports[candidate.count] = HeartbeatSampleFile.portBit(update.port);
                candidate.positions[candidate.count++] = position;
                if (candidate.count == PER_ELEVATOR) {
                    chosen.put(update.elevatorId, candidate); pending.remove(update.elevatorId);
                    if (complete()) break;
                }
            }
        }

        private long spoolMessage(RawHeartbeat raw) throws IOException {
            long position = spool.length();
            spool.seek(position);
            spool.writeUTF(raw.topic);
            spool.writeInt(raw.partition);
            spool.writeLong(raw.offset);
            spool.writeLong(raw.kafkaTimestampMs);
            spool.writeInt(raw.key == null ? -1 : raw.key.length);
            if (raw.key != null) spool.write(raw.key);
            spool.writeInt(raw.value.length);
            spool.write(raw.value);
            return position;
        }

        private RawHeartbeat readMessage(long position) throws IOException {
            spool.seek(position);
            String topic = spool.readUTF();
            int partition = spool.readInt();
            long offset = spool.readLong();
            long timestamp = spool.readLong();
            int keyLength = spool.readInt();
            byte[] key = keyLength < 0 ? null : new byte[keyLength];
            if (key != null) spool.readFully(key);
            byte[] value = new byte[spool.readInt()];
            spool.readFully(value);
            return new RawHeartbeat(value, key, topic, partition, offset, timestamp);
        }

        int finish() throws IOException {
            if (!complete()) throw new IOException("未收齐目标数据，不生成文件");
            Map<Long, SelectedMessage> messages = new HashMap<>();
            for (Candidate candidate : chosen.values()) {
                for (int i = 0; i < candidate.count; i++) {
                    long position = candidate.positions[i], time = candidate.times[i];
                    SelectedMessage message = messages.computeIfAbsent(position, ignored -> new SelectedMessage(position, time));
                    message.ports |= candidate.ports[i];
                }
            }
            List<SelectedMessage> ordered = new ArrayList<>(messages.values());
            ordered.sort(Comparator.comparingLong((SelectedMessage message) -> message.createdTime)
                    .thenComparingLong(message -> message.position));
            Path dataTemp = Files.createTempFile(output.getParent(), ".heartbeat-data-", ".tmp");
            Path index = HeartbeatSampleFile.indexPath(output), indexTemp = null;
            try {
                indexTemp = Files.createTempFile(output.getParent(), ".heartbeat-index-", ".tmp");
                try (BufferedOutputStream data = new BufferedOutputStream(Files.newOutputStream(dataTemp));
                     BufferedWriter metadata = Files.newBufferedWriter(indexTemp, StandardCharsets.UTF_8)) {
                    HeartbeatSampleFile.writeHeader(metadata);
                    for (SelectedMessage message : ordered) {
                        RawHeartbeat raw = readMessage(message.position);
                        data.write(raw.value);
                        data.write('\n');
                        HeartbeatSampleFile.writeEntry(metadata, raw, message.ports);
                    }
                }
                // Publish the data last so its presence means the index is already available.
                Files.createLink(index, indexTemp);
                try { Files.createLink(output, dataTemp); }
                catch (IOException failure) {
                    try { Files.deleteIfExists(index); }
                    catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                    throw failure;
                }
            } finally {
                try { Files.deleteIfExists(dataTemp); }
                finally { if (indexTemp != null) Files.deleteIfExists(indexTemp); }
            }
            return ordered.size();
        }

        @Override public void close() throws IOException {
            try { spool.close(); }
            finally { Files.deleteIfExists(spoolPath); }
        }
    }

    static final class Options {
        String mode, topics; boolean confirmStopped;
        Path config = Paths.get(ROOT, "config/local.properties"), output = Paths.get(ROOT, "data.txt");

        static Options parse(String[] args) {
            if (args.length == 0 || !Arrays.asList("sample", "advance-time", "release-lock").contains(args[0])) {
                throw new IllegalArgumentException("Usage: sample|advance-time|release-lock [--config PATH] [--topics LIST] [--output data.txt] [--confirm-stopped]");
            }
            Options value = new Options(); value.mode = args[0];
            java.util.Set<String> seen = new java.util.HashSet<>();
            for (int i = 1; i < args.length; i++) {
                String option = args[i];
                if (!seen.add(option)) throw new IllegalArgumentException("参数重复: " + option);
                if (option.equals("--confirm-stopped")) { value.confirmStopped = true; continue; }
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) throw new IllegalArgumentException("参数缺少值: " + option);
                switch (option) {
                    case "--config": value.config = Paths.get(args[++i]); break;
                    case "--output": value.output = Paths.get(args[++i]); break;
                    case "--topics": value.topics = String.join(",", ReaderConfig.parseInputTopics(args[++i])); break;
                    default: throw new IllegalArgumentException("未知参数: " + option);
                }
            }
            if (!value.mode.equals("sample") && (value.topics != null || seen.contains("--output"))) {
                throw new IllegalArgumentException("--topics/--output仅用于sample");
            }
            if (value.confirmStopped && !value.mode.equals("release-lock")) throw new IllegalArgumentException("确认释放仅用于release-lock");
            return value;
        }
    }
}
