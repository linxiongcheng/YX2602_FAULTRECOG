package com.hitachi.yx2602.heartbeat.tools.perf;

import com.hitachi.yx2602.heartbeat.ReaderConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 真实心跳拷贝工具：无消费组只读拉取源 Topic（默认 heartbeat3）最近 N 条真实原始消息，
 * 原字节转发至测试 Topic（默认 heartbeat3_test），绝不提交位点、不干扰生产消费组。
 */
public final class HeartbeatPerfTopicCopier {
    private HeartbeatPerfTopicCopier() { }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        ReaderConfig config = ReaderConfig.load(options.config);
        String targetTopic = options.toTopic == null ? config.inputTopics.get(0) : options.toTopic;
        requireSafeCopy(options.fromTopic, targetTopic, config.errorTopic);
        copy(config, options.fromTopic, targetTopic, options.count);
    }

    static void requireSafeCopy(String fromTopic, String toTopic, String errorTopic) {
        if (fromTopic == null || fromTopic.isBlank()) throw new IllegalArgumentException("源Topic不能为空");
        HeartbeatPerfDataGenerator.requireSafeTopic(toTopic, errorTopic);
        if (fromTopic.equals(toTopic)) {
            throw new IllegalArgumentException("源Topic与目标Topic不能相同: " + fromTopic);
        }
    }

    static Properties consumerProperties(ReaderConfig config) {
        Properties props = config.connectionProperties();
        props.setProperty("bootstrap.servers", config.bootstrapServers);
        props.setProperty("client.id", "heartbeat-perf-copier");
        props.setProperty("key.deserializer", ByteArrayDeserializer.class.getName());
        props.setProperty("value.deserializer", ByteArrayDeserializer.class.getName());
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("allow.auto.create.topics", "false");
        props.setProperty("auto.offset.reset", "none");
        props.setProperty("fetch.min.bytes", "65536");
        props.setProperty("fetch.max.bytes", "52428800");
        props.setProperty("max.partition.fetch.bytes", "10485760");
        props.setProperty("max.poll.records", "5000");
        return props;
    }

    static Map<TopicPartition, Long> computePartitionQuotas(Map<TopicPartition, Long> available, long requested) {
        Map<TopicPartition, Long> quotas = new LinkedHashMap<>();
        long totalAvailable = 0;
        for (long count : available.values()) totalAvailable += Math.max(0L, count);
        long target = Math.min(requested, totalAvailable);
        if (target <= 0) {
            available.keySet().forEach(tp -> quotas.put(tp, 0L));
            return quotas;
        }
        long assigned = 0;
        for (Map.Entry<TopicPartition, Long> entry : available.entrySet()) {
            long cap = Math.max(0L, entry.getValue());
            long share = (long) Math.floor((double) cap * target / totalAvailable);
            share = Math.min(cap, share);
            quotas.put(entry.getKey(), share);
            assigned += share;
        }
        long remaining = target - assigned;
        while (remaining > 0) {
            boolean progressed = false;
            for (Map.Entry<TopicPartition, Long> entry : available.entrySet()) {
                if (remaining == 0) break;
                long cap = Math.max(0L, entry.getValue());
                long cur = quotas.get(entry.getKey());
                if (cur < cap) {
                    quotas.put(entry.getKey(), cur + 1);
                    remaining--;
                    progressed = true;
                }
            }
            if (!progressed) break;
        }
        return quotas;
    }

    /** 保持同梯顺序的同时均匀铺满目标分区：优先按 key 哈希，无 key 且目标分区更多时按 EId1 哈希，否则按原分区号取模。 */
    static int targetPartition(int srcPartition, int srcPartitionCount, int dstPartitionCount, byte[] key, byte[] value) {
        if (dstPartitionCount <= 1) return 0;
        if (dstPartitionCount <= srcPartitionCount) return Math.floorMod(srcPartition, dstPartitionCount);
        if (key != null && key.length > 0) return Math.floorMod(Arrays.hashCode(key), dstPartitionCount);
        long eid = extractFirstEid(value);
        if (eid > 0) return Math.floorMod(Long.hashCode(eid), dstPartitionCount);
        return Math.floorMod(srcPartition, dstPartitionCount);
    }

    static long extractFirstEid(byte[] value) {
        if (value == null || value.length < 8) return -1L;
        String text = new String(value, StandardCharsets.UTF_8);
        for (String field : new String[]{"\"EId1\"", "\"EId2\"", "\"EId3\""}) {
            int idx = text.indexOf(field);
            if (idx < 0) continue;
            int pos = idx + field.length();
            while (pos < text.length() && (text.charAt(pos) == ' ' || text.charAt(pos) == '\t' || text.charAt(pos) == ':')) pos++;
            if (pos < text.length() && text.charAt(pos) == '"') pos++;
            long num = 0;
            int digits = 0;
            while (pos < text.length()) {
                char c = text.charAt(pos);
                if (c >= '0' && c <= '9') {
                    num = num * 10 + (c - '0');
                    digits++;
                    pos++;
                } else break;
            }
            if (digits > 0 && num > 0) return num;
        }
        return -1L;
    }

    private static void copy(ReaderConfig config, String fromTopic, String toTopic, long requestedCount) throws Exception {
        Properties consumerProps = consumerProperties(config);
        Properties producerProps = HeartbeatPerfDataGenerator.producerProperties(config);

        List<TopicPartition> srcPartitions = new ArrayList<>();
        Map<TopicPartition, Long> begins;
        Map<TopicPartition, Long> ends;
        int dstPartitionCount;
        try (KafkaConsumer<byte[], byte[]> probe = new KafkaConsumer<>(consumerProps)) {
            List<PartitionInfo> srcInfos = probe.partitionsFor(fromTopic);
            if (srcInfos == null || srcInfos.isEmpty()) {
                throw new IllegalStateException("源Topic不存在或无可用分区: " + fromTopic);
            }
            srcInfos.stream().sorted(Comparator.comparingInt(PartitionInfo::partition))
                    .forEach(info -> srcPartitions.add(new TopicPartition(fromTopic, info.partition())));
            begins = probe.beginningOffsets(srcPartitions);
            ends = probe.endOffsets(srcPartitions);

            List<PartitionInfo> dstInfos = probe.partitionsFor(toTopic);
            if (dstInfos == null || dstInfos.isEmpty()) {
                throw new IllegalStateException("目标Topic不存在或无可用分区，请先创建: " + toTopic);
            }
            dstPartitionCount = dstInfos.size();
        }

        Map<TopicPartition, Long> available = new LinkedHashMap<>();
        long totalAvailable = 0;
        for (TopicPartition tp : srcPartitions) {
            long avail = Math.max(0L, ends.getOrDefault(tp, 0L) - begins.getOrDefault(tp, 0L));
            available.put(tp, avail);
            totalAvailable += avail;
        }
        if (totalAvailable == 0) {
            throw new IllegalStateException("源Topic当前没有可读消息: " + fromTopic);
        }
        Map<TopicPartition, Long> quotas = computePartitionQuotas(available, requestedCount);
        long targetTotal = quotas.values().stream().mapToLong(Long::longValue).sum();
        if (targetTotal < requestedCount) {
            System.out.printf(Locale.ROOT,
                    "提示: 源Topic %s 当前可用消息共 %d 条，少于请求的 %d 条，将拷贝全部可用消息。%n",
                    fromTopic, totalAvailable, requestedCount);
        }

        System.out.printf(Locale.ROOT,
                "开始只读拷贝: from=%s (%d分区) -> to=%s (%d分区) | 目标条数=%d | 不提交源消费位点%n",
                fromTopic, srcPartitions.size(), toTopic, dstPartitionCount, targetTotal);

        AtomicLong copied = new AtomicLong();
        AtomicReference<Throwable> firstError = new AtomicReference<>();
        long startedAt = System.nanoTime();

        List<TopicPartition> active = new ArrayList<>();
        for (TopicPartition tp : srcPartitions) {
            if (quotas.getOrDefault(tp, 0L) > 0) active.add(tp);
        }
        ExecutorService pool = Executors.newFixedThreadPool(active.size());
        List<Future<?>> futures = new ArrayList<>(active.size());
        for (TopicPartition tp : active) {
            long endOffset = ends.get(tp);
            long quota = quotas.get(tp);
            long startOffset = endOffset - quota;
            futures.add(pool.submit(() -> copyPartition(consumerProps, producerProps, tp, srcPartitions.size(),
                    toTopic, dstPartitionCount, startOffset, endOffset, quota, copied, firstError)));
        }

        long lastReportNs = startedAt;
        long lastCopied = 0;
        try {
            while (!allDone(futures)) {
                Thread.sleep(1000);
                if (firstError.get() != null) break;
                long nowNs = System.nanoTime();
                if (nowNs - lastReportNs >= TimeUnit.SECONDS.toNanos(10)) {
                    long current = copied.get();
                    double windowSec = (nowNs - lastReportNs) / 1e9;
                    double totalSec = (nowNs - startedAt) / 1e9;
                    double recentRate = (current - lastCopied) / Math.max(0.001, windowSec);
                    double avgRate = current / Math.max(0.001, totalSec);
                    double pct = current * 100.0 / targetTotal;
                    long remainingSec = avgRate > 0 ? Math.round((targetTotal - current) / avgRate) : -1;
                    System.out.printf(Locale.ROOT,
                            "拷贝进度: %d/%d (%.2f%%) | 当前速率: %.0f 条/秒 | 平均速率: %.0f 条/秒 | 预计剩余: %ds%n",
                            current, targetTotal, pct, recentRate, avgRate, remainingSec);
                    lastReportNs = nowNs;
                    lastCopied = current;
                }
            }
            for (Future<?> future : futures) future.get();
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(30, TimeUnit.SECONDS);
        }

        Throwable error = firstError.get();
        if (error != null) throw new IllegalStateException("真实数据拷贝失败: " + error.getMessage(), error);

        double totalSec = Math.max(0.001, (System.nanoTime() - startedAt) / 1e9);
        System.out.printf(Locale.ROOT,
                "拷贝完成: from=%s -> to=%s 实际写入=%d 条 | 耗时=%.2fs | 平均速率=%.0f 条Kafka消息/秒%n",
                fromTopic, toTopic, copied.get(), totalSec, copied.get() / totalSec);
    }

    private static boolean allDone(List<Future<?>> futures) {
        for (Future<?> future : futures) if (!future.isDone()) return false;
        return true;
    }

    private static void copyPartition(Properties consumerProps, Properties producerProps, TopicPartition srcTp,
                                      int srcPartitionCount, String toTopic, int dstPartitionCount,
                                      long startOffset, long endOffset, long quota,
                                      AtomicLong copied, AtomicReference<Throwable> firstError) {
        long read = 0;
        int emptyPolls = 0;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProps);
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerProps)) {
            consumer.assign(Collections.singletonList(srcTp));
            consumer.seek(srcTp, startOffset);
            while (read < quota && firstError.get() == null) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    if (consumer.position(srcTp) >= endOffset || ++emptyPolls >= 10) break;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (record.offset() >= endOffset || read >= quota || firstError.get() != null) break;
                    int dstPart = targetPartition(srcTp.partition(), srcPartitionCount, dstPartitionCount,
                            record.key(), record.value());
                    Long ts = record.timestamp() > 0 ? record.timestamp() : null;
                    ProducerRecord<byte[], byte[]> out = new ProducerRecord<>(toTopic, dstPart, ts, record.key(), record.value());
                    producer.send(out, (metadata, exception) -> {
                        if (exception != null) firstError.compareAndSet(null, exception);
                        else copied.incrementAndGet();
                    });
                    read++;
                }
                if (consumer.position(srcTp) >= endOffset) break;
            }
            producer.flush();
        } catch (Throwable error) {
            firstError.compareAndSet(null, error);
        }
    }

    static final class Options {
        Path config = Paths.get(HeartbeatPerfDataGenerator.DEFAULT_CONFIG);
        String fromTopic = "heartbeat3";
        String toTopic;
        long count = 10_000_000L;

        static Options parse(String[] args) {
            Options o = new Options();
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    throw new IllegalArgumentException("参数缺少值: " + arg);
                }
                switch (arg) {
                    case "--config": o.config = Paths.get(args[++i]); break;
                    case "--from": o.fromTopic = args[++i].trim(); break;
                    case "--to": o.toTopic = args[++i].trim(); break;
                    case "--count": o.count = Long.parseLong(args[++i]); break;
                    default:
                        throw new IllegalArgumentException(
                                "Usage: [--config PATH] [--from heartbeat3] [--to heartbeat3_test] [--count 10000000]");
                }
            }
            if (o.count <= 0) throw new IllegalArgumentException("--count 必须大于 0");
            if (o.fromTopic.isEmpty()) throw new IllegalArgumentException("--from 不能为空");
            return o;
        }
    }
}
