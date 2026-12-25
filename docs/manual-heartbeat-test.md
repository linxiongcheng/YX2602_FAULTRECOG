# 手动采样、文件一次性导入与测试表时间推进

手动测试使用统一脚本 bin/heartbeat-test.sh。采样、一次性导入和常驻更新时间分别通过 sample、import 和 advance-time 子命令执行。原HeartbeatReaderJob、KafkaSource、解析器、生产Sink、原配置和建表SQL均未修改。

## 固定约定

| 项目 | 行为 |
| --- | --- |
| 采样来源 | 当前配置的输入Topic，可通过采样工具的--topics覆盖 |
| 读取起点 | 从Kafka当前最新位点开始实时消费，并按配置（默认10分钟）过滤过期的旧CreatedDate |
| 电梯数量 | 1000台，以最先凑齐10个不同CreatedDate的有效电梯为准 |
| 每梯数据 | 10条不同CreatedDate的有效单梯心跳，按CreatedDate递增导入 |
| 文件 | 默认项目根目录的data.txt保存原始Kafka消息，data.txt.index保存来源和选中端口 |
| 一次性导入 | 固定写入PUBLIC.HB_STATE_TEST，导入前自动清空该测试表 |
| 测试表结构 | 复用现有字段：每梯10条历史及1条最新快照，总计11000行 |
| 时间语义 | 保留文件原始CreatedDate，仅测试链路关闭10分钟过期过滤 |
| 常驻更新 | 每30秒将测试表全部行的CreatedDate和CREATED_TIME_MS同时加30秒 |

采样使用固定Kafka消费者组 `heartbeat-test-sampler`，手动分配分区且不提交消费位点。每次启动都按当时的Kafka记录时间戳定位最近30分钟的读取起点。不会修改原消费组位点，不向Kafka或生产异常Topic写消息。原有业务作业可以继续运行。

测试表还使用专用二进制类型HeartbeatTestRowV4、HeartbeatTestKeyV2及独立索引，辅助控制缓存为HB_STATE_TEST_CONTROL。测试操作使用该控制缓存互斥；导入作业完成前不能启动时间更新程序，重新导入前必须停止更新时间程序。所有表名固定，不接受指定生产表名的参数。

## 1. 内网编译准备

在内网同步最新测试源码和 bin/heartbeat-test.sh，用 Java 11 构建：

```bash
source /opt/flink-1.20.5/conf/cdh-env.sh
export JAVA_HOME=/opt/java11
export PATH=/opt/java11/bin:$PATH
cd /home/xiong/projects/YX2602_FAULTRECOG
mvn -DskipTests clean package
```

如果有提交节点日志采集器/统计程序正在使用该目录JAR，先记录并停止这些辅助进程，编译完成后重新启动；不需要为新增入口停止业务Flink作业或重启Ignite。此处生成的是正常构建产物，不额外整理部署压缩包。

所有工具默认读取原config/local.properties中的连接及认证参数，只读配置，不写回。Test Sink的历史条数固定10，不加载生产共享HDFS历史条数策略。

## 2. 手动采集data.txt

使用配置中的Topic列表：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh sample
```

只采heartbeat3时：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh sample \
  --topics heartbeat3
```

指定另一份连接配置或输出路径：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh sample \
  --config /实际路径/local.properties \
  --topics heartbeat1,heartbeat2,heartbeat3 \
  --output /home/xiong/projects/YX2602_FAULTRECOG/data.txt
```

程序每约10秒显示已凑齐梯数、候选数及读取消息数。读取历史不足时会继续运行等待实时数据，不以少量样本冒充1000台。有效性使用原HeartbeatValidator及HeartbeatSplitter，空端口、不合法端口和重复业务时间不计入每梯10条。

data.txt逐字节保存选中的Kafka消息值，所有端口值、字段顺序、空格和原有换行均保留。消息之间用额外的LF分隔，共用同一条Kafka消息的多个选中端口只保存一次原文。配套的data.txt.index记录每条消息的原始字节数、Topic、分区、offset、Kafka时间戳、选中端口和原始Kafka key。端口列使用位标记，1、2、4分别对应端口1、2、3，可以相加。文件顺序按原始CreatedDate排序，便于导入时按时间递增处理。同一条原文可包含未选中或解析异常的端口。

候选消息临时存储到输出目录的隐藏.part文件，内存保存时间、磁盘位置和端口。凑齐后先发布索引，再发布数据文件。输出或索引任一已存在时拒绝覆盖，重新采样前将旧文件另存或使用其他--output路径。旧格式曾改写端口值，缺少新版索引，需重新采样。搬运新版样本时两份文件要放在同一目录并保持同名配对，例如data-other.txt和data-other.txt.index。

原始消息数量看采样结束时的输出，也可以统计索引中除表头外的行数：

```bash
tail -n +2 /home/xiong/projects/YX2602_FAULTRECOG/data.txt.index | wc -l
```

一条原消息可能贡献多条单梯心跳，因此原始消息数量可以少于10000。计数不受原文内部换行影响。单梯样本总数仍为10000。

## 3. 一次性Flink导入

先确认没有时间更新程序运行，再执行：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh import
```

使用其他数据文件时，传入它的绝对路径：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh import \
  /home/xiong/projects/YX2602_FAULTRECOG/data-other.txt
```

也可以将采样、一次性导入与后台启动时间推进全流程合并执行（自动停止旧的 `advance-time` 进程、先采到同目录临时文件成功后原子替换目标文件、提交 Flink 导入并等待 YARN 应用 `FINISHED/SUCCEEDED`，最后后台启动 `advance-time` 写日志到 `logs/heartbeat-test-time.log` 并输出 PID）：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh run-all \
  --topics heartbeat3 \
  --output /home/xiong/projects/YX2602_FAULTRECOG/data-raw.txt
```

只需合并采样与导入（不自动启动时间推进）时，可执行 `sample-and-import`；停止后台时间推进可执行 `bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh stop-advance-time`。

脚本以YARN Application提交com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatFileTestJob，一起分发配置、数据和索引，应用名为yx2602-heartbeat-file-test。**每次成功通过文件检查后都会清空HB_STATE_TEST已有行**；不会删除或清空HB_STATE，不加载生产Savepoint，也不调用生产KafkaSource。

入口先核对原文与索引能否配对、每个选中端口能否解析，以及是否满足1000台、每台10条、同梯时间严格递增，再对两份文件分别计算SHA256。文件不完整或选中端口校验不通过时，不开始清理测试表。已有测试表结构不属于本测试程序时会拒绝操作；不自动DROP表。

复用原校验和解析类处理整条原始消息，拆分后按索引保留选中端口写入测试表。端口解析错误写到测试作业的TaskManager日志，可搜索“测试样本端口解析错误”并用Topic、分区、offset找回原文。上游文件读取、校验和拆分固定单路，保证每梯记录顺序；keyBy后的判断及Test Sink使用配置的parallelism。测试Split/Ordering实例关闭过期过滤。

TaskManager按索引中的字节长度读取每条原文，结束时再次核对两份文件的SHA256。Sink复用原异步批量写入器、专用测试Store及10槽位历史结构，完成后刷出最后一批。不自动重启/循环重放；失败时可能留下部分测试数据，排除问题后重新运行入口会重新校验和清空测试表。

请等待该Application最终FINISHED，而不只是看到提交成功。完成后查询：

```sql
SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST;
SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE SLOT=-1;
SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE SLOT>=0;
SELECT EID, COUNT(*) FROM PUBLIC.HB_STATE_TEST GROUP BY EID LIMIT 20;
```

预期分别为11000、1000、10000，每梯11行。其中最新快照与一条历史代表同一次心跳，所以是10000条不同心跳，不是11000次推送。导入后验证不通过会报告错误，不能视为完整导入。

测试Flink入口使用配置中的Checkpoint存储，Flink以新JobID分目录，不恢复旧状态。命令行直接使用新Java入口时参数为 `--config FILE --data FILE [--job-name NAME]`。脚本不会自动启动监控采集器；需要性能摘要时可用原collect-heartbeat-logs.sh为测试Application单独采集。

## 4. 启动常驻时间更新程序

确认一次性导入已FINISHED后，在提交节点运行：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh advance-time
```

程序在第一次等待30秒后更新，后续按30秒周期执行，单线程不重叠。每次使用固定测试表的UPDATE，同时执行：

```sql
CREATEDDATE = DATEADD('SECOND',30,CREATEDDATE)
CREATED_TIME_MS = CREATED_TIME_MS + 30000
```

历史行和SLOT=-1一起推进；UpdatedDate、SendTime、业务字段、DB_SEQUENCE、STORED_AT_MS、PART_DAY等全部保持不变。跨日后PART_DAY仍是采样时的日期，这是按“其他字段不变”保留的行为。

保留历史时间意味着加30秒不会自动把旧数据校准到当前时钟。它只是让已有测试窗口整体平移，不新增心跳、不重新读取data.txt、不重放Kafka，也不代表原业务链路收到新消息。系统时间跳变或程序中断期间不会按当前时间重新对齐。

后台运行可使用：

```bash
mkdir -p /home/xiong/projects/YX2602_FAULTRECOG/logs
nohup bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh advance-time \
  > /home/xiong/projects/YX2602_FAULTRECOG/logs/heartbeat-test-time.log 2>&1 < /dev/null &
```

查看和停止：

```bash
tail -F /home/xiong/projects/YX2602_FAULTRECOG/logs/heartbeat-test-time.log
ps -eo pid,args | grep '[c]om.hitachi.yx2602.heartbeat.tools.manual.HeartbeatTestTool advance-time'
```

用 `kill 实际测试更新时间进程PID` 停止，正常关闭时释放测试锁。前台运行按Ctrl+C。不要为停止此工具重启Ignite或停止生产Flink作业。

启动时确认测试表11000行；后续条数改变、测试锁丢失、表消失或客户端错误时退出。对响应丢失的加法UPDATE不盲目重试，避免一次周期加60秒；异常后先检查测试状态，必要时重新导入再启动。原生内存淘汰可能使测试记录或控制键消失，此时需恢复测试数据；本工具不提供集群故障恢复。

## 异常退出遗留锁

kill -9或节点故障可能留下HB_STATE_TEST_CONTROL中的锁。新版启动import或advance-time时会先检查锁的持有者。若YARN确认该应用已FINISHED、FAILED或KILLED，或者锁来自同一Linux系统启动、同一进程命名空间和同一用户且对应PID已消失，就自动释放。运行中的程序仍占有锁。YARN状态查不到、进程来自其他节点或系统已重启时，需要人工核实。

旧版锁只记录操作名称和随机编号。升级后若仍有这种锁，先确认所有测试导入Application及时间更新进程都已停止，再执行一次：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/heartbeat-test.sh release-lock --confirm-stopped
```

该命令只释放测试控制键。之后按原命令重试导入或启动更新时间程序。

## 本地验证与现场验收

本地测试使用独立回环地址的Ignite 2.18.0及真实Flink运行时。已覆盖采样去重/排序/单梯提取、最近30分钟起点和空历史回退、完整文件门禁、1000×10一次性导入、旧测试行清理、11000行时间字段一起加30秒且其他列不变、互斥和失锁退出。测试对生产结构HB_STATE保留样本，逐次比较完整行内容前后相同。

最终JAR另以独立Java进程连接测试服务，验证专用表创建、写入和时间UPDATE不需要在Ignite服务端部署应用类。脚本通过Bash语法和提交参数模拟检查；内网Kafka实际采集和YARN文件分发还需现场运行验收，未连接或修改真实内网服务。未生成部署压缩包。

2026-12-02验证：新增功能7项工具测试、3项真实Flink/Ignite集成测试及1项独立JAR测试均通过；全量275项单测及11项集成测试的功能检查通过，共286项。原有PackagedPerformanceReportIT的watch场景在Windows退出后存在临时process.log占用，常规清理阶段报错；最终全量验证仅通过命令参数 `-Djunit.jupiter.tempdir.cleanup.mode.default=NEVER` 保留临时目录，原测试和业务文件均未改动，所有功能断言仍执行。
