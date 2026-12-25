# 1 亿条 Kafka 心跳解析与 Ignite 写入性能压测说明

本套压测工具完全独立于生产作业：
- **输入 Topic**：`heartbeat3_test`（代码硬性禁止向 `heartbeat1/heartbeat2/heartbeat3` 灌数或执行压测作业）
- **消费组与检查点**：独立消费组 `heartbeat3-perf-test`（**开启 Kafka 每 5 秒自动提交**，可在 Kafka 实时查看消费组与 LAG），**关闭 Flink Checkpoint**（不写 HDFS、无周期性刷写屏障，直接测解析与写库吞吐）
- **异常 Topic**：沿用 `errors-heartbeat3`（造数工具产出 100% 合法完整 41 字段心跳，正常压测 0 异常）
- **Ignite 目标表**：固定隔离表 **`PUBLIC.HB_STATE_PERF_TEST`**（独立缓存、二进制类型与索引），每次压测启动前自动建表并清空，绝不触碰生产表 `PUBLIC.HB_STATE` 或 `PUBLIC.HB_STATE_TEST`
- **统计口径**：消费、解析、Ignite 写入均统一按 **Kafka 消息条数/秒** 统计

## 1. 内网构建与准备

同步最新源码、配置 [perf-test.properties](../config/perf-test.properties) 与脚本 [heartbeat-perf-test.sh](../bin/heartbeat-perf-test.sh) 后，使用 Java 11 构建：

```bash
export JAVA_HOME=/opt/java11
export PATH=/opt/java11/bin:$PATH
cd /home/xiong/projects/YX2602_FAULTRECOG
mvn -DskipTests clean package
```

提前在 Kafka 创建测试 Topic `heartbeat3_test`（建议分区数不小于压测并行度，如 6 或 12，并注意确认 Kafka 磁盘空间能容纳 1 亿条压缩后数据，LZ4 压缩后约 10～20 GB）：

```bash
kafka-topics --bootstrap-server bigdata-kafka1:9092 \
  --create --topic heartbeat3_test --partitions 6 --replication-factor 1
```

## 2. 准备测试数据（方式 A：拷贝真实数据 / 方式 B：内存模拟造数）

### 方式 A：直接从 `heartbeat3` 只读拷贝 1000 万条真实数据（推荐还原真实流量分布）

```bash
# 无消费组只读拉取 heartbeat3 最近 1000 万条真实原始消息 -> heartbeat3_test（不提交任何源位点）
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-perf-test.sh copy \
  --from heartbeat3 --to heartbeat3_test --count 10000000
```

- 按源分区多线程并发拉取最近数据，按 key / `EId1` 保序铺满目标分区，不干扰生产消费组 `heartbeat3-reader`。
- 若不想将真实数据中的历史格式异常再次写入生产 `errors-heartbeat3`，建议压测前在 `config/perf-test.properties` 中把 `kafka.error.topic` 改为独立测试异常 Topic（如 `errors-heartbeat3_test`）。

### 方式 B：内存高速模拟造数（用于测试 100% 有效落库的极限吞吐）

建议先用 10 万条快速验证全链路，再灌 1 亿条：

```bash
# 快速试跑 10 万条验证链路
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-perf-test.sh generate \
  --count 100000 --elevators 1000 --ports 1 --threads 4

# 正式灌入 1 亿条（10000 台梯 × 每梯 10000 条严格递增心跳；Ignite 内存仅保留约 11 万行，安全不挤爆内存）
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-perf-test.sh generate \
  --count 100000000 --elevators 10000 --ports 1 --threads 8
```

常用参数：
- `--count`：总发送 Kafka 消息条数（默认 `100000000`）
- `--elevators`：压测电梯台数（默认 `10000`，每台在 Ignite 中最多占 11 行）
- `--ports`：每条 Kafka 消息包含的有效电梯端口数（`1`、`2` 或 `3`，默认 `1`；设为 `3` 可测试一拖三拆分且按 Kafka 条数计吞吐）
- `--threads`：并发生产者线程数（默认 `8`）

造数工具按电梯组固定路由到同一分区并按时间严格递增发送，保证 Flink 读取后 0 乱序、0 重复、0 过期，100% 真实压测解析与写库。

## 3. 启动 Flink 压测作业（常驻不停止 + 自动提交位点）

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-perf-test.sh run
```

- 默认从 `heartbeat3_test` 的 `earliest` 开始**无界常驻消费（不会自动停止）**，同时每 5 秒向 Kafka 自动提交消费进度（可在 Kafka 用 `kafka-consumer-groups --describe --group heartbeat3-perf-test` 实时查看 LAG 下降）。
- 启动时自动拉起日志采集器，持续收集所有 TaskManager 的性能摘要到 `logs/heartbeat-monitor-<ApplicationID>.log`。
- 如需读完当前末尾自动停止，追加 `--bounded`；如需保留压测表已有数据不清空，追加 `--keep-table`。

## 4. 查看按 Kafka 消息条数统计的性能报告

作业运行中或结束后均可执行（自动按作业名 `yx2602-heartbeat3-perf-test` 定位本次压测日志，自动带 `--as-of-latest`）：

```bash
# 简洁版（3 行查看消费、解析、Ignite写入的平均与峰值吞吐）
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-perf-test.sh report --simple

# 完整 Markdown 报告（含各阶段耗时、批大小、latest_read/putAll/commit 占比与各子任务队列）
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-perf-test.sh report
cat /home/xiong/projects/YX2602_FAULTRECOG/logs/heartbeat-performance-24h-yx2602-heartbeat3-perf-test.md
```

压测结束后，可按需清理 Ignite 压测表中的临时行（不会影响生产表）：

```sql
DELETE FROM PUBLIC.HB_STATE_PERF_TEST;
```
