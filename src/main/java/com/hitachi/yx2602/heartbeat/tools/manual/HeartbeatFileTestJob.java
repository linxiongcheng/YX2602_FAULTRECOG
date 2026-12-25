package com.hitachi.yx2602.heartbeat.tools.manual;

import com.hitachi.yx2602.heartbeat.*;
import com.hitachi.yx2602.heartbeat.monitor.HeartbeatDiagnostics;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Bounded manual test: file source, unchanged shared parsers, fixed isolated Ignite test sink. */
public final class HeartbeatFileTestJob {
    private static final Logger LOG = LoggerFactory.getLogger(HeartbeatFileTestJob.class);

    private HeartbeatFileTestJob() { }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        ReaderConfig config = ReaderConfig.load(options.config);
        // Validate before acquiring the test-table lock or clearing any existing test data.
        HeartbeatTestTool.ValidatedSample sample = HeartbeatTestTool.validateFile(options.data, config, HeartbeatTestTool.ELEVATORS);
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "file-import");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            store.prepareAndClear();
            System.out.println("测试表已清空: PUBLIC.HB_STATE_TEST；保留文件原始时间，仅测试关闭过期过滤；只读取一次。");
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            HeartbeatReader.configureEnvironment(env, config);
            // File imports are deliberately not restored/restarted against partially written test windows.
            env.setRestartStrategy(RestartStrategies.noRestart());
            attach(env, options.data.toString(), sample, config, lease.token);
            env.execute(options.jobName);
            store.verifyCount(HeartbeatTestTool.ELEVATORS);
            System.out.println("测试导入完成: 1000台梯、10000条历史、1000条最新快照，共11000行。生产表未参与本测试。");
        }
    }

    static void attach(StreamExecutionEnvironment env, String file, HeartbeatTestTool.ValidatedSample sample,
                       ReaderConfig config, String owner) {
        SingleOutputStreamOperator<HeartbeatMessage> validated = env.addSource(new FileSource(file, sample.checksum))
                .name("test-file-source").uid("heartbeat-test-file-source-v1").setParallelism(1)
                .process(new HeartbeatReader.ValidationFunction(config.futureSkewMs, config.monitorLogIntervalMs))
                .name("test-validation").uid("heartbeat-test-validation-v1").setParallelism(1);
        SingleOutputStreamOperator<ElevatorUpdate> split = validated
                .process(new HeartbeatParser.SplitFunction(Long.MAX_VALUE, config.monitorLogIntervalMs))
                .name("test-split-no-expiry").uid("heartbeat-test-split-v1").setParallelism(1);
        validated.getSideOutput(HeartbeatReader.ValidationFunction.ERRORS).addSink(new FailOnError())
                .name("test-validation-errors").uid("heartbeat-test-validation-errors-v1").setParallelism(1);
        split.getSideOutput(HeartbeatParser.SplitFunction.ERRORS).addSink(new LogParseError())
                .name("test-parser-errors").uid("heartbeat-test-parser-errors-v1").setParallelism(1);
        Map<String, Integer> portsBySource = sample.portsBySource;
        split.filter(update -> {
                    String source = HeartbeatTestTool.sourceId(update.sourceTopic, update.sourcePartition, update.sourceOffset);
                    Integer ports = portsBySource.get(source);
                    if (ports == null) throw new IllegalStateException("采样索引没有找到来源=" + source);
                    return (ports & HeartbeatTestTool.portBit(update.port)) != 0;
                })
                .name("test-selected-ports").uid("heartbeat-test-selected-ports-v1").setParallelism(1)
                .keyBy(update -> update.elevatorId)
                .process(new HeartbeatParser.OrderingFunction(Long.MAX_VALUE, config.monitorLogIntervalMs))
                .name("test-ordering-no-expiry").uid("heartbeat-test-ordering-v1")
                .setParallelism(config.parallelism).setMaxParallelism(config.parserMaxParallelism)
                .addSink(new TestSink(config.ignite, owner))
                .name("Ignite HB_STATE_TEST only").uid("heartbeat-test-ignite-sink-v1").setParallelism(config.parallelism);
    }

    private static final class FileSource extends RichParallelSourceFunction<RawHeartbeat> {
        private final String file, checksum;
        private volatile boolean running = true;
        FileSource(String file, String checksum) { this.file = file; this.checksum = checksum; }

        @Override public void run(SourceContext<RawHeartbeat> context) throws Exception {
            String actual = HeartbeatTestTool.scanSample(Paths.get(file), (record, ports) -> {
                if (!running) return;
                synchronized (context.getCheckpointLock()) { context.collect(record); }
            });
            if (running && !checksum.equals(actual)) throw new IllegalStateException("测试数据或索引已变化，停止测试");
        }

        @Override public void cancel() { running = false; }
    }

    private static final class FailOnError extends RichSinkFunction<String> {
        @Override public void invoke(String value, Context context) {
            throw new IllegalArgumentException("测试文件存在消息校验错误: " + value);
        }
    }

    private static final class LogParseError extends RichSinkFunction<String> {
        @Override public void invoke(String value, Context context) {
            LOG.warn("测试样本端口解析错误: {}", value);
        }
    }

    private static final class TestSink extends RichSinkFunction<ElevatorUpdate> implements CheckpointedFunction {
        private final IgniteConfig config;
        private final String owner;
        private transient AsyncHeartbeatWriter writer;
        private transient HeartbeatDiagnostics diagnostics;
        TestSink(IgniteConfig config, String owner) { this.config = config; this.owner = owner; }

        @Override public void open(Configuration parameters) {
            diagnostics = HeartbeatDiagnostics.forTask("ignite_sink", getRuntimeContext(), config.monitorLogIntervalMs);
            diagnostics.start();
            try { writer = new AsyncHeartbeatWriter(config, new HeartbeatTestIgniteStore(config, owner, diagnostics), diagnostics); }
            catch (RuntimeException failure) { diagnostics.close(); throw failure; }
        }

        @Override public void invoke(ElevatorUpdate update, Context context) throws Exception { writer.submit(update); }
        @Override public void finish() throws Exception { writer.flush(); }
        @Override public void snapshotState(FunctionSnapshotContext context) throws Exception { writer.flush(); }
        @Override public void initializeState(FunctionInitializationContext context) { }
        @Override public void close() throws Exception {
            try { if (writer != null) writer.close(); }
            finally { if (diagnostics != null) diagnostics.close(); }
        }
    }

    static final class Options {
        Path config, data;
        String jobName = "yx2602-heartbeat-file-test";

        static Options parse(String[] args) {
            Options result = new Options(); Set<String> seen = new HashSet<>();
            for (int i = 0; i < args.length; i += 2) {
                if (i + 1 >= args.length || !seen.add(args[i]) || args[i + 1].isBlank() || args[i + 1].startsWith("--")) {
                    throw new IllegalArgumentException("Usage: --config FILE --data data.txt [--job-name NAME]");
                }
                switch (args[i]) {
                    case "--config": result.config = Paths.get(args[i + 1]); break;
                    case "--data": result.data = Paths.get(args[i + 1]); break;
                    case "--job-name": result.jobName = args[i + 1]; break;
                    default: throw new IllegalArgumentException("未知测试入口参数: " + args[i]);
                }
            }
            if (result.config == null || result.data == null) throw new IllegalArgumentException("必须指定--config和--data");
            return result;
        }
    }
}
