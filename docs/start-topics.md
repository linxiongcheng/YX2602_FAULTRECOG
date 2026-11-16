# 启动参数指定输入Topic

2026-11-16新增可选参数 `--topics TOPIC1,TOPIC2`，仅覆盖本次启动使用的kafka.input.topic，不写回配置文件。

## 启动示例

只消费heartbeat3：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/start-heartbeat.sh \
  --topics heartbeat3 --job-name yx2602-heartbeat3
```

消费heartbeat1、heartbeat2：

```bash
bash /home/xiong/projects/YX2602_FAULTRECOG/bin/start-heartbeat.sh \
  --topics heartbeat1,heartbeat2 --job-name yx2602-heartbeat12
```

这两个命令展示不同订阅方式，不会自动生成独立消费组或Checkpoint目录。准备并行运行两个作业时，仍需分别配置这些运行身份；不能认为仅改Topic和显示名称就已完成资源及消费进度隔离。

不传--topics时，继续使用配置文件中的kafka.input.topic。支持单个Topic和逗号分隔列表，列表元素周围空白可归一，含空白时应给整个列表加引号；不要传入空名称、重复名称、非法名称或配置的异常Topic。

`--topics`、`--job-name`、`--from-savepoint`（或-s）在启动脚本中的先后顺序不限，每种只能出现一次。脚本会先调用本地--check-config检查实际生效配置，失败时不提交YARN应用。

## Java入口与校验

Java应用参数仍以配置文件及运行模式开头，覆盖参数放在模式后面：

```text
--config local.properties --run --topics heartbeat3 --job-name yx2602-heartbeat3
```

也可只在提交节点校验，不连接Kafka或Ignite：

```bash
/opt/java11/bin/java -Dfile.encoding=UTF-8 \
  -jar /home/xiong/projects/YX2602_FAULTRECOG/target/heartbeat-reader-0.1.0.jar \
  --config /home/xiong/projects/YX2602_FAULTRECOG/config/local.properties \
  --check-config --topics heartbeat1,heartbeat2
```

运行和配置校验时会打印 `本次输入Topic: ...`，用于确认实际传参。不要将--check-config的成功当作已经开始消费。

--topics支持--run、--preview、--check-config、--check-ignite；历史条数发布/监视模式拒绝该参数。--job-name仍只支持--run和--preview。Java入口同时传入--job-name和--topics时，两者顺序不限；缺失值、重复选项及未知选项均报错。

## 配置优先级与消费进度

优先级为本次--topics高于文件kafka.input.topic。覆盖在环境变量展开和ReaderConfig校验前完成：例如文件中Topic值是未设置的占位符，本次提供有效--topics时不会再尝试解析被覆盖的旧值。配置文件其余参数继续按原规则展开和校验；组名、检查点、并行度、异常Topic和Ignite地址不受--topics影响。

参数只在新提交时生效，不热修改正在运行的作业，也不自动停止其他作业。传入列表最终用于KafkaSource订阅和所有输入分区的启动位点检查。已存在消费组位点继续沿用，仅缺失位点按原规则初始化到末尾；更换Topic不会自动清空或重置旧Topic位点。

现有Source关闭周期分区发现。若本次更改了订阅范围，不应直接恢复旧混合Topic的Savepoint来期待自动获得新的完整订阅；按既有多Topic切换流程使用已提交位点。订阅范围不变、仅更改显示名称时，可继续按原保存点流程恢复。

## 内网更新

同步HeartbeatReaderJob.java、ReaderConfig.java和bin/start-heartbeat.sh，在内网用Java 11重新编译JAR，再用新脚本提交。旧JAR不识别--topics，脚本预检会失败；只更新脚本或只修改配置不足以启用新参数。更新不会要求重建Ignite表。

本次只做参数能力及本地验证，未启动内网应用、修改消费位点或生成部署包。

Java 11定向验证62项相关测试通过，覆盖旧参数兼容、组合顺序、配置覆盖优先级、原文件不修改、异常Topic冲突、Source订阅及位点选择、独立JAR本地校验。另有8个启动脚本模拟场景通过，验证Topic转发、作业名和保存点组合、默认行为，以及非法参数在YARN提交前被拒绝。
