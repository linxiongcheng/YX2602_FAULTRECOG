# heartbeat3单分区积压与多Topic改动排查

## 结论与证据边界

当前代码仍用一个KafkaSource订阅heartbeat1、heartbeat2、heartbeat3，所有输入共享全局parallelism。新增Topic并不意味着分区会按消息量均匀分配，连接器按Topic名称哈希计算分区所属Reader。

已直接调用项目依赖的Flink Kafka连接器3.3.0-1.20中的 `KafkaSourceEnumerator.getSplitOwner(TopicPartition,int)` 验证：三个Topic各3分区、并行度6时，heartbeat3-0与heartbeat1-2、heartbeat2-1固定分配到同一个Reader 5，Reader 2空闲。单Topic heartbeat3、同样并行度6时，Reader 5只负责heartbeat3-0。

这是多Topic改动能够造成单个Reader负载上升的明确机制，且与用户描述“增加Topic之后，heartbeat3-0积压、其余两个正常”吻合。它是当前最有依据的性能回归候选；静态分配验证不能替代当前线上负载及实际分区分配日志，尚不能断定全部lag都由它造成。

本次仅排查和记录证据，没有修改产品代码、重置位点、重启服务或生成部署包。

## 版本差异核对

检查多Topic变更所在提交3019ca9及其父版本：

- HeartbeatReader从setTopics(config.inputTopic)变为setTopics(config.inputTopics)，继续使用一个KafkaSource。
- ReaderConfig解析逗号分隔输入列表，默认消费、检查点及可靠性配置没有因本次新增Topic而改为其他契约。
- 启动时收集所有输入的完整(topic,partition)，仅对缺失的组位点初始化到末尾；已存在的heartbeat3分区位点不在此次初始化的覆盖范围。
- 监控位点字段由仅分区号改为Topic加分区号，避免显示冲突；这不改变实际Kafka消费位点。
- 项目依赖的KafkaSourceBuilder.setTopics(String...)内部即委托setTopics(List)。因此新代码配置为单一heartbeat3时，订阅方式与旧代码等价。
- 同一提交另增加EID、INTID索引及启动索引检查。索引会增加共享Ignite写入维护开销，需要与Sink指标对比；这不是只针对Kafka分区0的条件分支。

尚未发现“只有heartbeat3-0被漏订阅”或“把不同Topic的同号分区提交位点混写”的代码证据。用户此前两次Kafka查询中，heartbeat3-0已提交位点仍推进109674，lag也对应下降；这些观察不支持完全停止读取的判断。

## 连接器实际分配算法

通过本地已安装JAR的字节码及实际调用确认：

```java
int startIndex = ((topic.hashCode() * 31) & 0x7fffffff) % parallelism;
int owner = (startIndex + partition) % parallelism;
```

算法不根据每个分区的消息量、消息大小或解析成本动态均衡。

### 单独heartbeat3，并行度6

| Source子任务 | 分配的分区 |
| --- | --- |
| 0 | heartbeat3-1 |
| 1 | heartbeat3-2 |
| 2 | 无 |
| 3 | 无 |
| 4 | 无 |
| 5 | heartbeat3-0 |

### 三个Topic各3分区，并行度6

| Source子任务 | 分配的分区 |
| --- | --- |
| 0 | heartbeat2-2、heartbeat3-1 |
| 1 | heartbeat3-2 |
| 2 | 无 |
| 3 | heartbeat1-0 |
| 4 | heartbeat1-1、heartbeat2-0 |
| 5 | heartbeat1-2、heartbeat2-1、heartbeat3-0 |

结果来自依赖本身的函数，不是另写一个近似公式推算。辅助调用源码及结果保存在 `.runtime/kafka-assignment-probe/AssignmentProbe.java` 和result.txt，验证不连接Kafka。

## 为什么会影响该分区

Reader 5负责拉取并交付三个分区的消息。当前图中Source、校验、分梯解析及异常输出处于同一上游处理链，分区之间会共享Reader处理资源及下游输出等待。keyBy在分梯解析之后，扩大Ignite Sink并发不会自动把heartbeat3-0的上游读取/校验/拆分分给多个Reader。

如果heartbeat1-2或heartbeat2-1带来较多消息、较大JSON或较多异常，Reader 5的读取/处理成本可明显增加；共享下游背压也可能放大等待。heartbeat3-2由Reader 1独占，heartbeat3-1仅与一个新增分区共用，因此三者出现不同推进速度具有可信的代码机制。

但“分配三个分区”不等于已证明超载：还需核对各分区新增速率、Reader 5实际推进、解析/emit耗时与Sink队列。某分区没有新增消息时，lag=0也不能证明它处理能力更强。

## 增大并行度的边界

同一依赖实际调用还验证：

- 并行度5时，heartbeat3-0同样与heartbeat1-2、heartbeat2-1共用Reader 3。
- 并行度8时，heartbeat3-0独占Reader 1，但Reader 3负责另外三个分区，仍有空闲Reader。
- 并行度9时，heartbeat3-0独占Reader 5，但Reader 6、7各负责两个分区，Reader 0、4空闲。

因此此前“9个分区、并行度9就能逐一独占Reader”的表述不准确。9是活跃Reader数量的理论上限，当前按Topic哈希的实际分配不保证达到该上限，也不保证负载均衡。不建议将盲目增大并行度当作已验证的修复。

## 线上最小确认

先确认当前运行作业提交时的kafka.input.topic及parallelism，而不是仅看后来修改的本地文件。若当前作业确为三个Topic、并行度6，可从该Application的监控汇总中找出heartbeat3-0所在Reader：

```bash
grep 'stage=validation' \
  /home/xiong/projects/YX2602_FAULTRECOG/logs/heartbeat-monitor-application_当前实际ID.log \
  | grep 'observed_offset_heartbeat3_p0=' | tail -n 3
```

预期这些行的subtask为5/6，并同时携带heartbeat1_p2、heartbeat2_p1、heartbeat3_p0三组观察位点。观察位点会保留到后续摘要，表示该Reader曾观察过这些分区，结合启动时Assigning splits to readers日志确认当前分配。

若已恢复/扩缩容旧状态、线上依赖或配置与本地不同，需要以实际分配日志为准。若已经拆成只订阅heartbeat3的独立作业，上述新增Topic共用Reader机制不适用；此时应核对当前作业原始分区速率、资源和下游等待，不能仅因二进制包含多Topic支持就认定仍共享。

## 处理方向

优先验证读资源隔离：按此前方案把heartbeat3单独作业运行，heartbeat1/2另一个作业。现有同一JAR加两份配置即可，保留/迁移已提交位点后比较；不要通过换全新组跳过积压制造“性能恢复”。共享Ignite仍需承载两个作业的合计写入量。

如果需要保留一个作业，则可另行设计两个独立KafkaSource，在keyBy之前合并有效数据，并明确各自并行度及状态恢复边界。当前排查未实施该改造，也没有修改第三方连接器的分区枚举器。

修复效果要在相近输入负载下对比heartbeat3-0的末尾/读取/提交位点变化及延迟，并观察Ignite有效吞吐和错误数。当前还缺11月13日之后的实际应用分配及性能日志，线上根因确认以补齐这一步为止。
