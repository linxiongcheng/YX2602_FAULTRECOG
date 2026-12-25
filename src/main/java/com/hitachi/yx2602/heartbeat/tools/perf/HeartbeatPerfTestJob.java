package com.hitachi.yx2602.heartbeat.tools.perf;

import com.hitachi.yx2602.heartbeat.*;
import com.hitachi.yx2602.heartbeat.monitor.HeartbeatDiagnostics;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Locale;
import java.util.Properties;

/**
 * 性能压测专用 Flink 作业：
 * 1) 默认从测试 Topic 的 earliest 开始常驻无界消费（不自动停止），并开启 Kafka 自动提交（每 5 秒上报位点，方便查看消费组与 LAG）；
 * 2) 关闭 Flink Checkpoint 与 10 分钟过期过滤，使预先堆满的历史压测消息全部进入真实解析与写库；
 * 3) 固定写入隔离表 PUBLIC.HB_STATE_PERF_TEST，绝不触碰生产表 HB_STATE 或 HB_STATE_TEST；
 * 4) 复用生产同一套校验、分梯解析、新旧判断、异步批量写入与 Kafka 条数统计埋点。
 */
public final class HeartbeatPerfTestJob {
    private HeartbeatPerfTestJob() { }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        ReaderConfig config = ReaderConfig.load(options.config, options.topics);
        for (String topic : config.inputTopics) {
            HeartbeatPerfDataGenerator.requireSafeTopic(topic, config.errorTopic);
        }
        String jobName = options.jobName == null ? config.jobName : options.jobName;
        System.out.println("压测输入Topic: " + String.join(",", config.inputTopics)
                + " | 消费组: " + config.groupId + " (自动提交=true, 5s)"
                + " | 异常Topic: " + config.errorTopic
                + " | 目标表: PUBLIC." + HeartbeatPerfIgniteStore.TABLE
                + " | 模式: " + (options.bounded ? "有界一次性(earliest->latest)" : "无界常驻(earliest起持续消费，不停止)"));

        HeartbeatPerfIgniteStore.prepareAndClear(config.ignite, !options.keepTable);
        System.out.println(options.keepTable
                ? "已校验压测表 PUBLIC.HB_STATE_PERF_TEST（保留已有行）。"
                : "已初始化并清空压测表 PUBLIC.HB_STATE_PERF_TEST；生产表未参与本次压测。");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configureEnvironment(env, config);
        buildGraph(env, config, options.bounded);

        long started = System.nanoTime();
        env.execute(jobName);
        double elapsedSec = Math.max(0.001, (System.nanoTime() - started) / 1e9);
        long rows = HeartbeatPerfIgniteStore.rowCount(config.ignite);
        System.out.printf(Locale.ROOT,
                "压测作业完成: job=%s 墙钟耗时=%.2fs PUBLIC.%s 当前总行数=%d%n",
                jobName, elapsedSec, HeartbeatPerfIgniteStore.TABLE, rows);
    }

    static void configureEnvironment(StreamExecutionEnvironment env, ReaderConfig config) {
        env.setParallelism(config.parallelism);
        // 压测作业不开启 Checkpoint，避免周期性刷写屏障与 HDFS 快照开销影响极限吞吐。
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                config.restartAttempts, Time.milliseconds(config.restartDelayMs)));
    }

    static Properties perfConsumerProperties(ReaderConfig config) {
        Properties props = config.consumerProperties();
        // 关闭 Checkpoint 时必须把 commit.offsets.on.checkpoint 置为 false，
        // 否则 Flink KafkaSource 会强制将 enable.auto.commit 覆盖为 false。
        props.setProperty("commit.offsets.on.checkpoint", "false");
        props.setProperty("enable.auto.commit", "true");
        props.setProperty("auto.commit.interval.ms", "5000");
        return props;
    }

    static void buildGraph(StreamExecutionEnvironment env, ReaderConfig config, boolean bounded) {
        KafkaSourceBuilder<RawHeartbeat> builder = KafkaSource.<RawHeartbeat>builder()
                .setBootstrapServers(config.bootstrapServers)
                .setTopics(config.inputTopics)
                .setGroupId(config.groupId)
                .setProperties(perfConsumerProperties(config))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new HeartbeatReader.Deserializer());
        if (bounded) {
            builder.setBounded(OffsetsInitializer.latest());
        }
        SingleOutputStreamOperator<HeartbeatMessage> validated = env
                .fromSource(builder.build(), WatermarkStrategy.noWatermarks(), "perf-kafka-source")
                .uid("heartbeat-perf-kafka-source-v1")
                .process(new HeartbeatReader.ValidationFunction(config.futureSkewMs, config.monitorLogIntervalMs))
                .name("perf-validation").uid("heartbeat-perf-validation-v1");
        HeartbeatReader.attachErrorSink(validated.getSideOutput(HeartbeatReader.ValidationFunction.ERRORS),
                config, "perf-validation-error-kafka", "heartbeat-perf-validation-error-v1");

        SingleOutputStreamOperator<ElevatorUpdate> split = validated
                .process(new HeartbeatParser.SplitFunction(Long.MAX_VALUE, config.monitorLogIntervalMs))
                .name("perf-split-no-expiry").uid("heartbeat-perf-split-v1");
        HeartbeatReader.attachErrorSink(split.getSideOutput(HeartbeatParser.SplitFunction.ERRORS),
                config, "perf-parser-error-kafka", "heartbeat-perf-parser-error-v1");

        split.keyBy(update -> update.elevatorId)
                .process(new HeartbeatParser.OrderingFunction(Long.MAX_VALUE, config.monitorLogIntervalMs))
                .name("perf-ordering-no-expiry").uid("heartbeat-perf-ordering-v1")
                .setMaxParallelism(config.parserMaxParallelism)
                .addSink(new PerfSink(config.ignite))
                .name("Ignite HB_STATE_PERF_TEST only").uid("heartbeat-perf-ignite-sink-v1");
    }

    private static final class PerfSink extends RichSinkFunction<ElevatorUpdate> {
        private static final long serialVersionUID = 1L;
        private final IgniteConfig config;
        private transient AsyncHeartbeatWriter writer;
        private transient HeartbeatDiagnostics diagnostics;

        PerfSink(IgniteConfig config) { this.config = config; }

        @Override public void open(Configuration parameters) {
            diagnostics = HeartbeatDiagnostics.forTask("ignite_sink", getRuntimeContext(), config.monitorLogIntervalMs);
            diagnostics.start();
            try { writer = new AsyncHeartbeatWriter(config, new HeartbeatPerfIgniteStore(config, diagnostics), diagnostics); }
            catch (RuntimeException error) { diagnostics.close(); throw error; }
        }

        @Override public void invoke(ElevatorUpdate update, Context context) throws Exception { writer.submit(update); }

        @Override public void finish() throws Exception {
            if (writer != null) writer.flush();
        }

        @Override public void close() throws Exception {
            try { if (writer != null) writer.close(); }
            finally { if (diagnostics != null) diagnostics.close(); }
        }
    }

    static final class Options {
        Path config;
        String jobName, topics;
        boolean bounded, keepTable;

        static Options parse(String[] args) {
            Options o = new Options();
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--config":
                        if (i + 1 >= args.length || args[i + 1].startsWith("--")) throw new IllegalArgumentException("缺少--config值");
                        o.config = Paths.get(args[++i]);
                        break;
                    case "--job-name":
                        if (i + 1 >= args.length || args[i + 1].startsWith("--")) throw new IllegalArgumentException("缺少--job-name值");
                        o.jobName = args[++i].trim();
                        break;
                    case "--topics":
                        if (i + 1 >= args.length || args[i + 1].startsWith("--")) throw new IllegalArgumentException("缺少--topics值");
                        o.topics = String.join(",", ReaderConfig.parseInputTopics(args[++i]));
                        break;
                    case "--bounded": o.bounded = true; break;
                    case "--unbounded": o.bounded = false; break;
                    case "--keep-table": o.keepTable = true; break;
                    default:
                        throw new IllegalArgumentException(
                                "Usage: --config PATH [--job-name NAME] [--topics LIST] [--bounded] [--keep-table]");
                }
            }
            if (o.config == null) throw new IllegalArgumentException("必须提供 --config PATH");
            if (o.jobName != null && o.jobName.isEmpty()) throw new IllegalArgumentException("--job-name 不能为空");
            return o;
        }
    }
}
