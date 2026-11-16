package com.hitachi.yx2602.heartbeat;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.file.Paths;

/** 作业入口：校验配置、检查 Ignite、预览数据或启动正式写入，具体模式由命令行指定。 */
public final class HeartbeatReaderJob {
    private HeartbeatReaderJob() { }

    public static void main(String[] args) throws Exception {
        LaunchOptions options = launchOptions(args);
        if (args[2].equals("--watch-history-config") || args[2].equals("--publish-history-config")) {
            try (IgniteConfig.HistoryPublisher publisher = new IgniteConfig.HistoryPublisher(Paths.get(args[1]))) {
                if (args[2].equals("--watch-history-config")) publisher.watch();
                else publisher.sync();
            }
            return;
        }
        ReaderConfig config = ReaderConfig.load(Paths.get(args[1]), options.topics);
        System.out.println("本次输入Topic: " + String.join(",", config.inputTopics));
        if (args[2].equals("--check-config")) {
            System.out.println("配置结构校验通过；未连接Kafka/Ignite或验证检查点存储权限。正式运行还要求ignite.addresses。");
            return;
        }
        boolean production = args[2].equals("--run");
        if (production || args[2].equals("--check-ignite")) {
            // 先检查数据库连接和表结构，避免检查失败时已经初始化 Kafka 消费位点。
            try (IgniteHeartbeatStore ignored = new IgniteHeartbeatStore(config.ignite, production)) {
                System.out.println("Ignite连接与缓存结构校验通过；新表使用服务端默认数据区域。纯内存及淘汰策略由服务端配置，客户端不验证；窗口允许因淘汰或重启丢失。");
            }
            if (!production) return;
        }
        System.out.println(production ? "RUN模式：读取、解析并事务写入Ignite 2.18.0。"
                : "PREVIEW模式：读取并解析心跳，打印单梯JSON且会推进消费位点；不写入Ignite。");
        Pipeline.execute(config, production, options.jobName == null ? config.jobName : options.jobName);
    }

    static String requestedJobName(String[] args) {
        return launchOptions(args).jobName;
    }

    static LaunchOptions launchOptions(String[] args) {
        if (args.length < 3 || (args.length - 3) % 2 != 0 || !args[0].equals("--config")
                || !(args[2].equals("--check-config") || args[2].equals("--preview")
                || args[2].equals("--check-ignite") || args[2].equals("--run")
                || args[2].equals("--watch-history-config") || args[2].equals("--publish-history-config"))) {
            throw new IllegalArgumentException(
                    "用法: --config /path/reader.properties --check-config|--check-ignite|--preview|--run|--watch-history-config|--publish-history-config [--job-name NAME，仅run/preview] [--topics TOPIC1,TOPIC2，仅读取/检查模式]");
        }
        LaunchOptions options = new LaunchOptions();
        for (int i = 3; i < args.length; i += 2) {
            if (args[i].equals("--job-name")) {
                if (options.jobName != null || !(args[2].equals("--run") || args[2].equals("--preview"))) {
                    throw new IllegalArgumentException("--job-name仅支持--run或--preview且不能重复，格式为--job-name NAME");
                }
                String name = args[i + 1];
                if (name == null || name.isBlank() || name.startsWith("-") || !name.equals(name.strip())
                        || name.contains("\n") || name.contains("\r")) {
                    throw new IllegalArgumentException("作业名不能为空、以-开头、含换行或首尾空白");
                }
                options.jobName = name;
            } else if (args[i].equals("--topics")) {
                if (options.topics != null || args[2].equals("--watch-history-config") || args[2].equals("--publish-history-config")) {
                    throw new IllegalArgumentException("--topics仅支持读取/检查模式且不能重复");
                }
                String topics = args[i + 1];
                if (topics == null || topics.startsWith("-")) throw new IllegalArgumentException("缺少合法的--topics参数值");
                options.topics = String.join(",", ReaderConfig.parseInputTopics(topics));
            } else {
                throw new IllegalArgumentException("未知启动参数: " + args[i]);
            }
        }
        return options;
    }

    static final class LaunchOptions {
        String jobName, topics;
    }

    // 配置同步入口不初始化流处理类；只有正式运行或预览时才加载Flink作业。
    private static final class Pipeline {
        static void execute(ReaderConfig config, boolean production, String jobName) throws Exception {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            HeartbeatReader.configureEnvironment(env, config);
            org.apache.flink.streaming.api.datastream.DataStream<ElevatorUpdate> updates =
                    HeartbeatParser.build(HeartbeatReader.build(env, config), config);
            if (production) IgniteHeartbeatSink.attach(updates, config.ignite);
            else updates.print("heartbeat-parsed-preview").uid("heartbeat-parsed-preview-v1");
            env.execute(jobName);
        }
    }
}
