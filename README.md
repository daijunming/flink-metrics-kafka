## 配置详细说明（参数&默认）
https://nightlies.apache.org/flink/flink-docs-release-1.19/zh/docs/ops/metrics/#list-of-all-variables
https://nightlies.apache.org/flink/flink-docs-release-1.19/zh/docs/deployment/metric_reporters/
| 参数 | 作用 | 默认值 | 说明 |  
|------|------|--------|------|  
| `metrics.reporter.kafka.factory.class` | Flink自动发现Reporter | 必填 | 固定类名 |  
| `metrics.reporter.kafka.bootstrap.servers` | Kafka集群地址 | 无 | 支持多节点逗号分隔 |  
| `metrics.reporter.kafka.topic` | 发送主题 | flink-metrics | 可选 |  
| `metrics.reporter.kafka.interval` | Flink采样间隔 | 30 SECONDS | 建议 >= 15 SECONDS |  
| `metrics.reporter.kafka.enable.priority.queue` | 是否按优先级队列 | true | 不建议改动 |  
| `metrics.reporter.kafka.queue.capacity` | 发送队列深度 | 2000 | 低资源可减 |  
| `metrics.reporter.kafka.batch.size` | 批量发送最大条数 | 100 | 建议勿太大 |  
| `metrics.reporter.kafka.filter.include` | 包含哪些指标 | 空（全上报） | 用逗号分隔 |  
| `metrics.reporter.kafka.filter.exclude` | 排除哪些指标 | 空 | 推荐合理过滤无用的/大数量指标 |  
| `metrics.reporter.kafka.filter.priority` | 各类指标优先级 | 空（智能） | numRecordsIn:4,checkpoint:5等 |  
| `metrics.reporter.kafka.<kafka原生参数>` | 透传Kafka Producer配置 | 见Kafka官方 | Only advanced users |  

metrics.reporter.promgateway.filter.excludes: taskmanager.Status.*:*:*;taskmanager.job.task.Shuffle.*:*:*;taskmanager.job.task:*:*;taskmanager.job.task.operator:*:*

metrics.reporter.promgateway.filter.includes: taskmanager.job.task.operator.KafkaSourceReader.KafkaConsumer:*:*;jobmanager:numRunningJobs:`*`

metrics.reporter.promgateway.filter.includes=*:dqc*,uptime,taskSlotsTotal,numRegisteredTaskManagers,taskSlotsAvailable,numberOfFailedCheckpoints,numRestarts,lastCheckpointDuration,Used,Max,Total,Count,Time:gauge,meter,counter,histogram

metrics.reporter.prometheus.filter.includes: "*.Status.JVM.CPU.*,*.Status.JVM.Memory.*,*.Status.JVM.GarbageCollector.*,*.Status.Network.*,*.job.*.numRecords*,*.job.*.numLateRecords*,*.job.*.numRestarts,*.job.*.fullRestarts,*.job.*.downtime,*.job.*.lastCheckpointSize,*.job.*.lastCheckpointDuration,*.job.*.numberOfCompletedCheckpoints,*.job.*.numberOfFailedCheckpoints,*.Shuffle.Netty.*,*.Status.Shuffle.*,*.job.*.operator.*Kafka*,*.job.*.operator.KafkaConsumer.*,*.job.*.operator.KafkaProducer.*"


以下是针对Flink 1.19.2版本整理的关键监控指标，按照重要性和类别分类，特别包含了与外部数据源相关的指标。这些指标是保障Flink作业稳定运行和性能优化的核心依据：




# Flink 1.19.2 关键监控指标整理

基于 Flink 1.19.2 版本的代码分析，我为您整理了以下关键监控指标，按照重要性和类别进行分类：

## 1. 数据处理指标（吞吐量、延迟）

### 核心吞吐量指标
- **numRecordsIn/numRecordsOut**: 记录输入/输出数量
- **numBytesIn/numBytesOut**: 字节输入/输出数量
- **records/s**: 每秒处理记录数
- **bytes/s**: 每秒处理字节数

这些指标在 Flink 的源和汇操作器中被广泛使用。 [1](#0-0)

### 延迟指标
- **latency**: 端到端延迟
- **processing_time**: 处理时间
- **event_time**: 事件时间

## 2. Checkpoint 相关指标

### 关键 Checkpoint 指标
- **end_to_end_duration**: 从触发到完成的端到端时长
- **state_size**: 状态大小
- **processed_data**: 处理的数据量
- **persisted_data**: 持久化的数据量
- **alignment_buffered**: 对齐缓冲数据量（背压指标）

这些指标可通过 REST API 端点 `/jobs/:jobid/checkpoints` 获取，包含最小值、最大值、平均值和百分位数等统计信息。 [2](#0-1)

### Checkpoint 状态指标
- **checkpoints_total**: 总 Checkpoint 数量
- **checkpoints_completed**: 完成的 Checkpoint 数量
- **checkpoints_failed**: 失败的 Checkpoint 数量

## 3. 资源使用指标

### 内存指标
- **heap_memory_used**: 堆内存使用量
- **heap_memory_committed**: 堆内存承诺量
- **non_heap_memory_used**: 非堆内存使用量
- **direct_memory_used**: 直接内存使用量

### CPU 指标
- **cpu_usage**: CPU 使用率
- **cpu_load**: CPU 负载

TaskManager 的资源使用指标可通过 REST API 获取。 [2](#0-1)

## 4. 错误和异常指标

### 异常跟踪指标
- **exception_count**: 异常总数
- **failure_rate**: 失败率
- **restart_count**: 重启次数

Flink 维护详细的异常历史记录，包括时间戳、失败标签等信息。 [2](#0-1)

## 5. 外部连接器指标

### Kafka 连接器指标
**消费者（Source）指标**：
- **records_consumed**: 消费的记录数
- **bytes_consumed**: 消费的字节数
- **consumer_lag**: 消费延迟
- **partition_lag**: 分区延迟

**生产者（Sink）指标**：
- **records_produced**: 生产的记录数
- **bytes_produced**: 生产的字节数
- **producer_errors**: 生产错误数

### 数据库连接器指标
- **records_written**: 写入记录数
- **write_errors**: 写入错误数
- **connection_errors**: 连接错误数

外部连接器的指标实现遵循 Flink 的通用指标架构。 [3](#0-2)

## 6. 背压指标

### 背压检测指标
- **backpressure_ratio**: 背压比例
- **busy_time**: 繁忙时间
- **idle_time**: 空闲时间
- **paused_time**: 暂停时间

背压指标在源操作器中进行跟踪，并与 TaskIOMetricGroup 集成。 [1](#0-0)

## 7. 水位线指标

### 水位线相关指标
- **current_watermark**: 当前水位线
- **watermark_lag**: 水位线延迟
- **watermark_alignment**: 水位线对齐状态

水位线指标在内部源分片指标组中定义。 [4](#0-3)

## 按重要性排序的核心指标

### 高优先级指标
1. **end_to_end_duration** - Checkpoint 端到端时长
2. **numRecordsIn/numRecordsOut** - 吞吐量指标
3. **backpressure_ratio** - 背压比例
4. **heap_memory_used** - 内存使用量
5. **exception_count** - 异常数量

### 中优先级指标
1. **consumer_lag** - Kafka 消费延迟
2. **state_size** - 状态大小
3. **cpu_usage** - CPU 使用率
4. **watermark_lag** - 水位线延迟
5. **checkpoints_failed** - 失败的 Checkpoint 数量

### 低优先级指标
1. **alignment_buffered** - 对齐缓冲数据
2. **idle_time** - 空闲时间
3. **non_heap_memory_used** - 非堆内存使用量
4. **producer_errors** - 生产者错误数
5. **restart_count** - 重启次数

## Notes

这些指标通过 Flink 的指标系统暴露，可以通过 REST API 查询或集成到外部监控系统（如 Prometheus、Grafana）中。对于生产环境，建议重点关注高优先级指标，并根据具体业务场景调整监控策略。外部连接器指标的可用性取决于所使用的具体连接器实现。



### **一、数据处理指标（吞吐量、延迟）**
**重要性：极高**  
直接反映作业的数据处理能力和时效性，是性能优化的核心依据。

| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **输入/输出吞吐量** | `taskmanager.numRecordsInPerSecond`<br>`taskmanager.numRecordsOutPerSecond` | 每秒输入/输出的记录数 | 波动超过±30%需关注 |
| **数据处理延迟** | `taskmanager.operator.latency.*` | 算子处理延迟（毫秒），包括处理时间、排队时间等 | 95%分位数超过500ms需优化 |
| **端到端延迟** | `job.endToEndLatency` | 数据从输入到输出的完整处理延迟 | 持续上升可能表示背压或资源不足 |


### **二、Checkpoint相关指标**
**重要性：极高**  
Checkpoint是Flink保证数据一致性和容错的核心机制，异常会导致故障恢复能力下降。

| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **Checkpoint成功率** | `job.checkpoint.succeeded.count`<br>`job.checkpoint.failed.count` | 成功/失败的Checkpoint次数 | 成功率低于99%立即排查 |
| **Checkpoint耗时** | `job.checkpoint.duration.*` | Checkpoint的持续时间（毫秒） | 超过配置的`checkpoint.timeout`需优化 |
| **Checkpoint大小** | `job.checkpoint.size` | Checkpoint的大小（字节） | 异常增大可能表示状态膨胀 |
| **State大小** | `job.operator.state.size` | 算子的状态大小（字节） | 持续增长可能导致OOM或性能下降 |


### **三、资源使用指标**
**重要性：高**  
确保Flink作业在YARN或其他资源管理器上稳定运行，避免资源耗尽导致的崩溃。

| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **JVM堆内存使用** | `taskmanager.jvm.memory.heap.used`<br>`jobmanager.jvm.memory.heap.used` | TaskManager/JobManager的JVM堆内存使用量（字节） | 超过80%需警惕OOM风险 |
| **CPU使用率** | `taskmanager.cpu.load`<br>`jobmanager.cpu.load` | TaskManager/JobManager的CPU使用率（0-1） | 持续超过0.9需增加资源 |
| **网络流量** | `taskmanager.network.bytes.in`<br>`taskmanager.network.bytes.out` | 网络输入/输出流量（字节/秒） | 异常突增可能表示数据倾斜 |
| **磁盘IO** | `taskmanager.disk.ioutils.total` | 磁盘IO总时间（毫秒） | 高IO可能导致Checkpoint缓慢 |


### **四、错误和异常指标**
**重要性：高**  
及时发现作业运行中的异常，避免数据丢失或业务中断。

| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **Task失败次数** | `taskmanager.task.failed` | Task的失败次数 | 非零值需立即排查 |
| **异常抛出率** | `taskmanager.operator.exceptions` | 算子抛出异常的频率 | 持续>0需检查代码逻辑 |
| **反序列化失败** | `taskmanager.source.deserializationErrors` | 数据源反序列化失败次数 | 非零值可能表示数据格式异常 |


### **五、外部连接器指标（Kafka、Database等）**
**重要性：极高**  
反映与外部系统交互的稳定性和性能，是端到端数据链路的关键环节。

#### **Kafka连接器指标**
| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **消费组Lag** | `taskmanager.source.kafka.consumer.group.*.lag` | Kafka消费组的滞后消息数 | 持续增长可能表示消费能力不足 |
| **生产发送延迟** | `taskmanager.sink.kafka.producer.record.send.latency` | Kafka生产者发送延迟（毫秒） | 超过100ms需检查Kafka集群 |
| **生产失败率** | `taskmanager.sink.kafka.producer.errors` | Kafka生产者发送失败次数 | 非零值需检查Kafka连接 |

#### **JDBC/数据库连接器指标**
| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **数据库连接池状态** | `taskmanager.sink.jdbc.connection.pool.*` | 连接池的活跃连接数、等待数等 | 活跃连接数接近最大值需扩容 |
| **SQL执行时间** | `taskmanager.sink.jdbc.statement.execute.time` | SQL语句执行时间（毫秒） | 超过1秒需优化SQL或数据库 |

#### **文件系统连接器指标**
| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **文件写入延迟** | `taskmanager.sink.filesystem.write.latency` | 文件写入延迟（毫秒） | 高延迟可能表示存储系统压力大 |
| **文件打开失败** | `taskmanager.source.filesystem.open.failures` | 文件打开失败次数 | 非零值需检查文件权限或存储系统 |


### **六、背压指标**
**重要性：高**  
背压是Flink性能瓶颈的直观表现，及时发现并解决背压问题能显著提升吞吐量。

| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **背压等级** | `taskmanager.task.backpressure.level` | 任务的背压等级（0=无背压，1=中等，2=严重） | 超过1级需优化算子或增加资源 |
| **缓冲池利用率** | `taskmanager.network.buffer.pool.usage` | 网络缓冲池的使用率（0-1） | 超过0.8可能导致背压 |


### **七、水位线指标**
**重要性：中高**  
水位线（Watermark）是Flink处理事件时间的核心机制，异常会导致窗口计算不准确。

| 指标名称 | 指标路径模式 | 描述 | 监控建议 |
|-------------------------|-----------------------------------|------------------------------------------------------------------|--------------------------|
| **水位线生成延迟** | `taskmanager.source.watermark.delay` | 水位线生成的延迟时间（毫秒） | 持续增长可能表示数据源乱序严重 |
| **水位线停滞** | `taskmanager.operator.watermark.stalled` | 水位线是否停滞（布尔值） | true表示水位线不再推进，需排查 |


### **监控配置建议**
1. **告警阈值**：
    - Checkpoint成功率 < 99%
    - 堆内存使用率 > 80%
    - 背压等级 > 1
    - Kafka消费Lag持续增长 > 5分钟
    - Task失败次数 > 0

2. **可视化工具**：
    - 使用Grafana导入Flink官方Dashboard模板（ID: 13522或11455）
    - 针对外部连接器指标，可自定义Dashboard面板

3. **性能优化方向**：
    - 高背压 → 增加并行度或优化算子逻辑
    - 高内存使用率 → 优化状态管理或增加TaskManager内存
    - 消费Lag高 → 增加Kafka消费者并行度或优化Kafka集群

通过监控上述指标，可全面掌握Flink作业的健康状态，及时发现并解决潜在问题，保障数据处理的稳定性和高效性。