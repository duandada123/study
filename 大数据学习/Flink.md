JobManager、TaskManager、Container、Slot 之间的关系
**YARN 提供 Container，Container 中运行 Flink 进程，TaskManager 再把资源划分成 Slot，具体任务运行在 Slot 中。**

`YARN 集群
│
├─ Container
│   └─ JobManager
│       ├─ 接收作业
│       ├─ 生成执行图
│       ├─ 调度任务
│       └─ 向YARN申请资源
│
├─ Container
│   └─ TaskManager
│       ├─ Slot 1 → 执行Task/SubTask
│       ├─ Slot 2 → 执行Task/SubTask
│       └─ Slot 3 → 执行Task/SubTask
│
└─ Container
    └─ TaskManager
        ├─ Slot 1 → 执行Task/SubTask
        ├─ Slot 2 → 执行Task/SubTask
        └─ Slot 3 → 执行Task/SubTask`

## Container：YARN分配的资源容器

Container（资源） 属于 **YARN**，不是 Flink 自己的概念。
一个 Container 表示一份运行资源，例如：
```
Container
├─ 2个CPU Core
├─ 4GB内存
└─ 一个进程运行环境
```
在 Flink On YARN 中，YARN 通常会分配：
- 一个 Container 运行 JobManager（Flink 进程）；
- 若干个 Container 运行 TaskManager（Flink 进程）。

## JobManager：管理和调度作业

JobManager 是 Flink 集群的控制中心，主要负责：
- 接收客户端提交的作业；
- 将程序转换为 JobGraph 和 ExecutionGraph；
- 将任务分配给 TaskManager；
- 向 YARN 申请或释放 TaskManager 资源；
- 管理 Checkpoint；
- 处理任务失败与恢复；
- 监控作业运行状态。
JobManager 不执行处理任务，只负责分配和安排任务。

## TaskManager：执行具体任务
TaskManager 是 Flink 的工作进程，负责：

- 执行算子对应的 SubTask；
- 处理和传输数据；
- 管理任务运行时内存；
- 向 JobManager 汇报状态；
- 执行 Checkpoint。

每个 TaskManager 运行在一个 YARN Container 中，并包含一个或多个 Slot。

## Slot：TaskManager中的逻辑资源单位

Slot 属于 Flink，是 TaskManager 内部的逻辑资源划分。

例如，一个 TaskManager Container 拥有：
```
4个CPU Core
8GB内存
```
配置为两个 Slot 后，可以简单理解为：
```
TaskManager
├─ Slot 1：约2 Core、4GB
└─ Slot 2：约2 Core、4GB
```
Slot 决定 TaskManager 可以同时承载多少组并行任务。
## 5. Task与SubTask
假设代码中有：
```
source
    .map(...)
    .keyBy(...)
    .sum(...)
    .print();
```
设置并行度：
```
env.setParallelism(3);
```
每个算子会被拆成多个并行的 SubTask：
```
Map
├─ Map SubTask 0
├─ Map SubTask 1
└─ Map SubTask 2
```
这些 SubTask 最终由 JobManager 分配到不同 TaskManager 的 Slot 中运行。
```
JobManager
    │ 调度SubTask
    ▼
TaskManager 1
├─ Slot 1 → SubTask 0
└─ Slot 2 → SubTask 1

TaskManager 2
└─ Slot 1 → SubTask 2
```

## 6. Slot Sharing

需要注意：**一个 Slot 不一定只能运行一个 SubTask。**

Flink 默认启用 Slot Sharing，同一个作业中不同算子的 SubTask 可以共享一个 Slot。
假设：
```
Source → Map → Sink
并行度 = 3
```
如果没有 Slot Sharing，可能需要：
```
3个Source + 3个Map + 3个Sink = 9个Slot
```
启用默认 Slot Sharing 后，可以形成三条并行流水线：
```
Slot 1：Source-0 → Map-0 → Sink-0
Slot 2：Source-1 → Map-1 → Sink-1
Slot 3：Source-2 → Map-2 → Sink-2
```
因此一般只需要三个 Slot，而不是九个。

## 总结：
````
YARN用Container提供物理资源
        ↓
Container中运行JobManager和TaskManager
        ↓
JobManager负责管理和调度
        ↓
TaskManager负责执行任务
        ↓
TaskManager通过Slot提供并行执行能力
        ↓
具体的SubTask运行在Slot中
````

## 算子

**算子（Operator）就是数据处理流程中的一个处理环节**，比如读取数据、转换数据、过滤数据、输出结果。

这里：

|算子|做什么|
|---|---|
|Source|读取数据，例如读取 Kafka 消息|
|Map|转换每条数据，例如计算、修改字段|
|Filter|根据条件过滤数据|
|Sink|输出结果，例如写入数据库或打印|

**算子和并行度的关系：一个算子可以有多个实例，一起分担数据。**

# 关于Flink部署方式

## standalone模式

通过web ui提交

通过命令行提交


## yarn模式
前提条件：
- Flink 需要使用支持 Hadoop 的版本。
- Hadoop 版本需在 2.2 以上。
- 集群需要部署 HDFS 和 YARN。
部署流程：
1. 客户端向 YARN 的 `ResourceManager` 提交 Flink 应用。
2. `ResourceManager` 通知 `NodeManager` 分配 Container。
3. Flink 在 Container 中启动 `JobManager` 和 `TaskManager`。
4. Flink 根据作业需要的 Slot 数量动态申请 TaskManager 资源。
简单理解：
> Flink 负责计算，YARN 负责整个集群的资源分配和调度。

## 三种部署模式对比

| 模式               | 集群创建时间           | 资源共享     | 生命周期       | 适用场景              |
| ---------------- | ---------------- | -------- | ---------- | ----------------- |
| Session 会话模式     | 先启动集群，再提交作业      | 多个作业共享   | 独立于具体作业    | 多个短小作业            |
| Per-Job 单作业模式    | 每提交一个 Job 创建一个集群 | 不共享      | 与单个 Job 绑定 | 大型、长期运行作业         |
| Application 应用模式 | 每个应用创建一个集群       | 应用内部作业共享 | 与整个应用绑定    | 包含一个或多个 Job 的完整应用 |
### 2.1 Session 会话模式
特点：
- 先创建一个长期运行的 Flink 集群。
- 后续所有作业都提交到该集群。
- 作业共享 `Dispatcher`、`ResourceManager` 和计算资源。
- 集群不会因为某个作业结束而停止，需要手动关闭。
- 提交速度快，但资源隔离较差，一个作业异常可能影响其他作业。
适合规模较小、运行时间较短、数量较多的任务。
启动会话：
```
bin/yarn-session.sh -nm test
```
常见参数：
- `-d`：后台运行。
- `-jm`：设置 JobManager 内存。
- `-tm`：设置 TaskManager 内存。
- `-nm`：设置 YARN 页面显示的应用名称。
- `-qu`：指定 YARN 队列。
提交任务：
```
bin/flink run \
  -c com.atguigu.wc.StreamWordCount \
  FlinkTutorial-1.0-SNAPSHOT.jar
```
停止整个会话集群：
```
yarn application --kill application_xxx
```
### 2.2 Per-Job 单作业模式

特点：
- 一个 Job 对应一个独立的 Flink 集群。
- 每次提交作业都会单独向 YARN 申请资源。
- 作业之间资源隔离，互不影响。
- Job 结束后，对应的 Flink 集群自动销毁。
- 隔离性好，但频繁创建集群会增加启动开销。
适合规模较大、运行时间较长、需要资源隔离的任务。

提交命令：

```
bin/flink run -d \
  -t yarn-per-job \
  -c com.atguigu.wc.StreamWordCount \
  FlinkTutorial-1.0-SNAPSHOT.jar
```

早期版本写法：

```
bin/flink run -m yarn-cluster \
  -c com.atguigu.wc.StreamWordCount \
  FlinkTutorial-1.0-SNAPSHOT.jar
```

查询和取消作业：

```
bin/flink list \
  -t yarn-per-job \
  -Dyarn.application.id=application_XXXX_YY

bin/flink cancel \
  -t yarn-per-job \
  -Dyarn.application.id=application_XXXX_YY
```

取消 Job 时，对应的整个 Flink 集群也会停止。
### 2.3 Application 应用模式

这是文章重点推荐理解的模式。
前两种模式通常由客户端执行应用的 `main()` 方法并解析作业，再将作业提交给 JobManager。这样会使客户端承担：
- 下载依赖；
- 解析作业；
- 上传 JAR 和相关数据；
- 消耗大量网络与计算资源。

Application 模式将应用直接提交给 JobManager，由 JobManager 执行应用的 `main()` 方法。
特点：
- 一个应用对应一个 Flink 集群。
- 应用中即使包含多个 Job，也只创建一个集群。
- 减少客户端的资源和网络压力。
- 应用执行结束后，集群自动关闭。
提交命令：

```
bin/flink run-application \
  -t yarn-application \
  -c com.atguigu.wc.StreamWordCount \
  FlinkTutorial-1.0-SNAPSHOT.jar
```

还可以提前把 Flink 依赖和应用 JAR 上传到 HDFS：

```
bin/flink run-application \
  -t yarn-application \
  -Dyarn.provided.lib.dirs="hdfs://myhdfs/my-remote-flink-dist-dir" \
  hdfs://myhdfs/jars/my-application.jar
```
## 3. 最核心的区别

可以用一句话记忆：

- **Session：一个集群运行多个独立 Job。**
- **Per-Job：一个 Job 创建一个集群。**
- **Application：一个应用创建一个集群，应用可以包含多个 Job。**

其中最容易混淆的是 Per-Job 和 Application：

- Per-Job：客户端执行 `main()`，解析出的每个 Job 分别创建集群。
- Application：JobManager 执行 `main()`，整个应用只创建一个集群。

补充：阿里数据中台的部署方式

对比：

| 阿里体系           | Hadoop 开源体系                | 作用         |
| -------------- | -------------------------- | ---------- |
| DataWorks      | Airflow / DolphinScheduler | 工作流编排与定时调度 |
| MaxCompute SQL | Hive / Spark SQL           | 大数据计算引擎    |
| Fuxi（伏羲）       | YARN                       | 资源管理、任务调度  |
| Pangu（盘古）      | HDFS                       | 分布式存储      |

理解：
```
DataWorks
  │  负责开发、编排、定时调度、运维
  ▼
MaxCompute
  │  负责执行 SQL、MapReduce、Spark、UDF 等计算
  ▼
Fuxi（伏羲）
     负责底层资源管理与任务调度
```

DataWorks 负责编排和触发，MaxCompute 负责计算，Fuxi 负责底层资源调度。
准确说法是：
DataWorks 是上层调度编排平台，底层是不是 YARN，取决于绑定的计算引擎。绑定 MaxCompute 时主要由 Fuxi 调度；绑定 EMR、CDH 或 Hadoop 集群时才可能使用 YARN。

常见计算引擎：

| 计算引擎                 | 主要用途                           | 常见运行环境                           |
| -------------------- | ------------------------------ | -------------------------------- |
| **Flink**            | 实时流处理，也支持批处理                   | YARN、Kubernetes、Standalone       |
| **Spark**            | 离线批处理、SQL、机器学习，也支持流处理          | YARN、Kubernetes、Spark Standalone |
| **Hadoop MapReduce** | 传统离线批处理，分 Map、Reduce 阶段        | YARN                             |
| **Tez**              | 执行由多个处理阶段组成的计算图，常作为 Hive 的执行引擎 | YARN                             |
| **Trino / Presto**   | 交互式 SQL、跨数据源查询                 | 常驻查询集群，可部署在服务器或 Kubernetes       |
| **MaxCompute**       | 托管的数据仓库计算，支持 SQL、MR 等          | 阿里云托管，底层使用 Fuxi                  |
