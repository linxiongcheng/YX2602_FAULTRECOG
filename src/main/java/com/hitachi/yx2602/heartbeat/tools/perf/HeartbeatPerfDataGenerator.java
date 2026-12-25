package com.hitachi.yx2602.heartbeat.tools.perf;

import com.hitachi.yx2602.heartbeat.*;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** 性能压测造数工具：多线程向测试 Kafka Topic 高速写入格式完整、同梯 CreatedDate 严格递增的心跳消息。 */
public final class HeartbeatPerfDataGenerator {
    static final Set<String> FORBIDDEN_TOPICS = new HashSet<>(Arrays.asList("heartbeat1", "heartbeat2", "heartbeat3"));
    static final String DEFAULT_CONFIG = "/home/xiong/projects/YX2602_FAULTRECOG/config/perf-test.properties";
    private static final DateTimeFormatter CREATED_FORMAT = DateTimeFormatter.ofPattern("uuuu/M/d H:mm:ss", Locale.ROOT)
            .withZone(ZoneId.of("Asia/Shanghai"));

    private HeartbeatPerfDataGenerator() { }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        ReaderConfig config = ReaderConfig.load(options.config);
        String topic = options.topic == null ? config.inputTopics.get(0) : options.topic;
        requireSafeTopic(topic, config.errorTopic);
        generate(config, topic, options);
    }

    static void requireSafeTopic(String topic, String errorTopic) {
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("测试Topic不能为空");
        if (FORBIDDEN_TOPICS.contains(topic)) {
            throw new IllegalArgumentException("禁止向生产Topic灌入压测数据: " + topic);
        }
        if (topic.equals(errorTopic)) {
            throw new IllegalArgumentException("压测输入Topic不能与异常Topic相同: " + topic);
        }
    }

    static Properties producerProperties(ReaderConfig config) {
        Properties props = config.connectionProperties();
        props.setProperty("bootstrap.servers", config.bootstrapServers);
        props.setProperty("key.serializer", ByteArraySerializer.class.getName());
        props.setProperty("value.serializer", ByteArraySerializer.class.getName());
        props.setProperty("enable.idempotence", "false");
        props.setProperty("acks", "1");
        props.setProperty("retries", "3");
        props.setProperty("max.in.flight.requests.per.connection", "1");
        props.setProperty("compression.type", "lz4");
        props.setProperty("batch.size", "131072");
        props.setProperty("linger.ms", "10");
        props.setProperty("buffer.memory", "67108864");
        props.setProperty("request.timeout.ms", "30000");
        props.setProperty("delivery.timeout.ms", "120000");
        return props;
    }

    private static void generate(ReaderConfig config, String topic, Options options) throws Exception {
        int groupCount = options.elevators / options.ports;
        int threads = Math.min(options.threads, groupCount);
        int partitionCount;
        Properties producerProps = producerProperties(config);
        try (KafkaProducer<byte[], byte[]> probe = new KafkaProducer<>(producerProps)) {
            List<PartitionInfo> partitions = probe.partitionsFor(topic);
            if (partitions == null || partitions.isEmpty()) {
                throw new IllegalStateException("测试Topic不存在或无可用分区，请先创建: " + topic);
            }
            partitionCount = partitions.size();
        }

        long maxRounds = (options.count + groupCount - 1L) / groupCount + 10L;
        long baseTimeMs = ((System.currentTimeMillis() / 1000L) - maxRounds - 3600L) * 1000L;
        System.out.printf(Locale.ROOT,
                "开始灌数: topic=%s partitions=%d count=%d elevators=%d ports=%d groups=%d threads=%d baseEid=%d startTime=%s%n",
                topic, partitionCount, options.count, options.elevators, options.ports, groupCount,
                threads, options.baseEid, CREATED_FORMAT.format(Instant.ofEpochMilli(baseTimeMs)));

        AtomicLong sent = new AtomicLong();
        AtomicLong acked = new AtomicLong();
        AtomicReference<Throwable> firstError = new AtomicReference<>();
        long startedAt = System.nanoTime();

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<?>> futures = new ArrayList<>(threads);
        for (int t = 0; t < threads; t++) {
            final int threadIndex = t;
            final long quota = options.count / threads + (t < options.count % threads ? 1L : 0L);
            futures.add(pool.submit(() -> runWorker(producerProps, topic, partitionCount, threadIndex, threads,
                    groupCount, quota, options.baseEid, options.ports, baseTimeMs, sent, acked, firstError)));
        }

        long lastReportNs = startedAt;
        long lastAcked = 0;
        try {
            while (!allDone(futures)) {
                Thread.sleep(1000);
                Throwable error = firstError.get();
                if (error != null) break;
                long nowNs = System.nanoTime();
                if (nowNs - lastReportNs >= TimeUnit.SECONDS.toNanos(10)) {
                    long currentAcked = acked.get();
                    double windowSec = (nowNs - lastReportNs) / 1e9;
                    double totalSec = (nowNs - startedAt) / 1e9;
                    double recentRate = (currentAcked - lastAcked) / Math.max(0.001, windowSec);
                    double avgRate = currentAcked / Math.max(0.001, totalSec);
                    double pct = currentAcked * 100.0 / options.count;
                    long remainingSec = avgRate > 0 ? Math.round((options.count - currentAcked) / avgRate) : -1;
                    System.out.printf(Locale.ROOT,
                            "进度: %d/%d (%.2f%%) | 当前速率: %.0f 条/秒 | 平均速率: %.0f 条/秒 | 预计剩余: %ds%n",
                            currentAcked, options.count, pct, recentRate, avgRate, remainingSec);
                    lastReportNs = nowNs;
                    lastAcked = currentAcked;
                }
            }
            for (Future<?> future : futures) future.get();
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(30, TimeUnit.SECONDS);
        }

        Throwable error = firstError.get();
        if (error != null) throw new IllegalStateException("压测造数失败: " + error.getMessage(), error);

        double totalSec = Math.max(0.001, (System.nanoTime() - startedAt) / 1e9);
        System.out.printf(Locale.ROOT,
                "灌数完成: topic=%s total=%d 耗时=%.2fs 平均速率=%.0f 条Kafka消息/秒（单梯消息=%d）%n",
                topic, acked.get(), totalSec, acked.get() / totalSec, acked.get() * options.ports);
    }

    private static boolean allDone(List<Future<?>> futures) {
        for (Future<?> future : futures) if (!future.isDone()) return false;
        return true;
    }

    private static void runWorker(Properties props, String topic, int partitionCount, int threadIndex, int threads,
                                  int groupCount, long quota, long baseEid, int ports, long baseTimeMs,
                                  AtomicLong sent, AtomicLong acked, AtomicReference<Throwable> firstError) {
        int ownedCount = (groupCount - 1 - threadIndex) / threads + 1;
        StringBuilder buf = new StringBuilder(1024);
        long cachedRound = -1;
        String cachedDate = "";
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (long i = 0; i < quota && firstError.get() == null; i++) {
                int localGroup = (int) (i % ownedCount);
                long round = i / ownedCount;
                long groupIndex = threadIndex + (long) localGroup * threads;
                int partition = (int) (groupIndex % partitionCount);
                long createdMs = baseTimeMs + round * 1000L;
                if (round != cachedRound) {
                    cachedRound = round;
                    cachedDate = CREATED_FORMAT.format(Instant.ofEpochMilli(createdMs));
                }
                String json = buildPayload(buf, baseEid, ports, groupIndex, round, createdMs, cachedDate);
                byte[] value = json.getBytes(StandardCharsets.UTF_8);
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, partition, createdMs, null, value);
                sent.incrementAndGet();
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) firstError.compareAndSet(null, exception);
                    else acked.incrementAndGet();
                });
            }
            producer.flush();
        } catch (Throwable error) {
            firstError.compareAndSet(null, error);
        }
    }

    /** 构造包含完整 41 个业务字段的合法心跳 JSON，确保 0 校验/解析异常。 */
    static String buildPayload(StringBuilder buf, long baseEid, int ports, long groupIndex,
                               long round, long createdMs, String createdDateText) {
        buf.setLength(0);
        buf.append("{\"IntId\":").append(100000L + groupIndex)
                .append(",\"FId\":").append(200000L + groupIndex)
                .append(",\"Code\":\"000123\"")
                .append(",\"SendCount\":").append(round + 1L)
                .append(",\"ReceiveCount\":").append(round + 1L)
                .append(",\"SignalRssi\":24")
                .append(",\"NetworkType\":2")
                .append(",\"RecordStatus\":1")
                .append(",\"Status\":1")
                .append(",\"CreatedDate\":\"").append(createdDateText).append('"')
                .append(",\"UpdatedDate\":\"").append(createdDateText).append('"')
                .append(",\"SendTime\":").append(createdMs);
        for (int p = 1; p <= 3; p++) {
            if (p <= ports) {
                long eid = baseEid + groupIndex * ports + (p - 1);
                buf.append(",\"EId").append(p).append("\":").append(eid)
                        .append(",\"Floor").append(p).append("\":").append((round + p) % 30 + 1)
                        .append(",\"ACD").append(p).append("\":0")
                        .append(",\"Direction").append(p).append("\":").append(round % 3)
                        .append(",\"RS").append(p).append("\":1")
                        .append(",\"DoorLock").append(p).append("\":1")
                        .append(",\"IsActive").append(p).append("\":1")
                        .append(",\"IsDebug").append(p).append("\":0")
                        .append(",\"IsRepair").append(p).append("\":0")
                        .append(",\"IsPower").append(p).append("\":1")
                        .append(",\"IsDoor").append(p).append("\":0")
                        .append(",\"IsHardware").append(p).append("\":0")
                        .append(",\"IsCall").append(p).append("\":0")
                        .append(",\"RunTotal").append(p).append("\":").append(10000L + round)
                        .append(",\"RunTime").append(p).append("\":").append(50000L + round)
                        .append(",\"Speed").append(p).append("\":150")
                        .append(",\"MainFaultCode").append(p).append("\":\"0000\"")
                        .append(",\"SubFaultCode").append(p).append("\":\"0000\"")
                        .append(",\"DoorCounter").append(p).append("\":").append(2000L + round)
                        .append(",\"SecDoorCouter").append(p).append("\":0")
                        .append(",\"Weight").append(p).append("\":450")
                        .append(",\"TCDA").append(p).append("\":0")
                        .append(",\"TCDB").append(p).append("\":0")
                        .append(",\"TCDC").append(p).append("\":0")
                        .append(",\"TCDStopOutsideDoor").append(p).append("\":0")
                        .append(",\"TCDOpenDoorRuning").append(p).append("\":0")
                        .append(",\"TCDEntrapment").append(p).append("\":0")
                        .append(",\"TCDDoor").append(p).append("\":0");
            } else {
                buf.append(",\"EId").append(p).append("\":0");
            }
        }
        buf.append('}');
        return buf.toString();
    }

    static final class Options {
        Path config = Paths.get(DEFAULT_CONFIG);
        String topic;
        long count = 100_000_000L;
        int elevators = 10_000;
        int ports = 1;
        int threads = 8;
        long baseEid = 10_000_001L;

        static Options parse(String[] args) {
            Options o = new Options();
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    throw new IllegalArgumentException("参数缺少值: " + arg);
                }
                switch (arg) {
                    case "--config": o.config = Paths.get(args[++i]); break;
                    case "--topic": o.topic = args[++i].trim(); break;
                    case "--count": o.count = Long.parseLong(args[++i]); break;
                    case "--elevators": o.elevators = Integer.parseInt(args[++i]); break;
                    case "--ports": o.ports = Integer.parseInt(args[++i]); break;
                    case "--threads": o.threads = Integer.parseInt(args[++i]); break;
                    case "--base-eid": o.baseEid = Long.parseLong(args[++i]); break;
                    default:
                        throw new IllegalArgumentException(
                                "Usage: [--config PATH] [--topic heartbeat3_test] [--count 100000000] "
                                        + "[--elevators 10000] [--ports 1..3] [--threads 8] [--base-eid 10000001]");
                }
            }
            if (o.count <= 0) throw new IllegalArgumentException("--count 必须大于 0");
            if (o.ports < 1 || o.ports > 3) throw new IllegalArgumentException("--ports 必须为 1、2 或 3");
            if (o.elevators < o.ports) throw new IllegalArgumentException("--elevators 不能小于 --ports");
            if (o.threads < 1 || o.threads > 64) throw new IllegalArgumentException("--threads 须在 1～64 之间");
            if (o.baseEid <= 0) throw new IllegalArgumentException("--base-eid 必须大于 0");
            return o;
        }
    }
}
