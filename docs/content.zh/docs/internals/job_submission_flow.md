---
title: "作业提交流程模块"
weight: 8
type: docs
aliases:
  - /zh/internals/job-submission-flow/
---

# 作业提交流程模块（基于 Flink 源码）

本文面向源码阅读，梳理 Flink 作业从客户端提交到集群执行的关键链路。内容主要对应 `flink-clients` 与 `flink-runtime` 模块，重点关注以下几类提交形态：

- CLI 提交（`flink run`）
- Application 模式提交
- REST 客户端提交

## 1. 模块总览

作业提交流程可分为 5 个阶段：

1. **入口解析阶段**：解析命令参数、构造 `PackagedProgram` 与 `ExecutionPlan`。
2. **客户端提交通道阶段**：通过 `ClusterClient`（常见实现为 `RestClusterClient`）将作业元信息与依赖上传到集群。
3. **Dispatcher 接入阶段**：`Dispatcher` 做校验、持久化、启动 `JobManagerRunner`。
4. **JobMaster 调度阶段**：`JobMaster` 启动调度器（`DefaultScheduler`）并驱动部署。
5. **Task 执行阶段**：`TaskExecutor` 接收部署描述并在 `Task` 中实例化 `TaskInvokable` 执行。

---

## 2. 关键类与职责

### 2.1 提交入口与客户端侧（`flink-clients`）

- `org.apache.flink.client.cli.CliFrontend`
  - `parseAndRun(String[] args)`：CLI 总入口，解析命令并分发到 `run` 等子命令。
  - `run(String[] args)`：处理 `flink run`，构建程序与运行参数。
  - `executeProgram(Configuration, PackagedProgram)`：调用客户端执行逻辑。
- `org.apache.flink.client.deployment.application.cli.ApplicationClusterDeployer`
  - `run(Configuration, ApplicationConfiguration)`：Application 模式入口，调用 `ClusterDescriptor.deployApplicationCluster(...)`。
- `org.apache.flink.client.deployment.application.PackagedProgramApplication`
  - `execute(...)`：在 application 集群内触发用户程序主逻辑，组装应用对应的执行计划并提交。
- `org.apache.flink.client.program.rest.RestClusterClient`
  - `submitJob(ExecutionPlan)`：构造 `JobSubmitRequestBody`、上传依赖文件并发起 REST 提交请求。

#### 2.1.1 Application 模式：`PackagedProgram` 从哪里来？客户端“提交”到哪里？

- **`PackagedProgram` 的来源（Application 模式）**
  - 客户端侧（`CliFrontend#run`）解析入口类、程序参数、Jar/依赖，构造 `ApplicationConfiguration`，并将这些信息写入 `Configuration`（以及上传/分发用户 Jar 与依赖）。
  - 集群侧入口（如 `YarnApplicationClusterEntryPoint` / `KubernetesApplicationClusterEntrypoint`）启动时，从 `Configuration` 反序列化 `ApplicationConfiguration`，再通过 `DefaultPackagedProgramRetriever` 重建 `PackagedProgram`。

- **客户端“提交”的对象（Application 模式）**
  - 客户端不是把 `JobGraph/ExecutionPlan` 直接提交给已存在的 `Dispatcher`；它提交的是“**创建并启动一个 Application 集群**”：
    - YARN：通过 `YarnClusterDescriptor.deployApplicationCluster(...)` 提交到 YARN（拉起 `YarnApplicationClusterEntryPoint`）。
    - Kubernetes：通过 `KubernetesClusterDescriptor.deployApplicationCluster(...)` 提交到 K8s API（拉起 `KubernetesApplicationClusterEntrypoint`）。
  - 作业的实际提交发生在集群内部：`Dispatcher` 启动后拿到 `PackagedProgramApplication`，调用其 `execute(...)` 执行用户 `main`；用户代码里的 `env.execute()` 触发 `EmbeddedExecutor`，最终通过 `dispatcherGateway.submitJob(...)` 把 `StreamGraph/ExecutionPlan` 提交给 `Dispatcher`。

#### 2.1.2 Session 模式：`PackagedProgram/ExecutionPlan` 从哪里来？客户端提交到哪里？

- **`PackagedProgram/ExecutionPlan` 的来源（Session 模式）**
  - 用户 `main` 在客户端进程执行：`CliFrontend#run` 在非 application target 分支中构建 `PackagedProgram`，随后调用 `CliFrontend.executeProgram(...)`。
  - 在执行过程中，用户代码 `env.execute()` 触发将 pipeline 转换为可提交的执行计划（`ExecutionPlan`/`StreamGraph` 等语义对象），由客户端侧执行器生成。

- **客户端“提交”的对象（Session 模式）**
  - 客户端直接把执行计划提交给集群的 `Dispatcher`：
    - 常见路径为 `RestClusterClient.submitJob(ExecutionPlan)`，通过 REST 将 `JobSubmitRequestBody` + 依赖文件上传到集群。
  - 提交完成后进入运行时主链路：`Dispatcher.submitJob(...) -> internalSubmitJob(...) -> persistAndRunJob(...) -> runJob(...)`。

### 2.2 集群接入与运行时（`flink-runtime`）

- `org.apache.flink.runtime.dispatcher.Dispatcher`
  - `submitJob(ExecutionPlan, Duration)`：接收提交请求的主入口。
  - `internalSubmitJob(ExecutionPlan)`：检查重复提交、任务状态、并发条件等。
  - `persistAndRunJob(ExecutionPlan)`：持久化作业并触发运行。
  - `runJob(...)`：创建并启动 `JobManagerRunner`。
- `org.apache.flink.runtime.jobmaster.JobMaster`
  - `onStart()` / `startJobExecution()`：启动 slot pool、注册资源管理器监听、启动调度流程。
- `org.apache.flink.runtime.scheduler.DefaultScheduler`
  - `startSchedulingInternal()`：启动调度策略。
  - `allocateSlotsAndDeploy(...)`：分配 slot 并触发部署。
- `org.apache.flink.runtime.scheduler.DefaultExecutionDeployer`
  - `allocateSlotsAndDeploy(...)`：为 execution 申请资源并在资源就绪后 `deploy(...)`。
- `org.apache.flink.runtime.taskexecutor.TaskExecutor`
  - `submitTask(TaskDeploymentDescriptor, JobMasterId, Duration)`：接收任务部署描述并创建运行任务。
- `org.apache.flink.runtime.taskmanager.Task`
  - `run()` / `doRun()`：装配运行环境、反射创建 `TaskInvokable`、执行与失败回收。

---

## 3. 提交流程时序（简化）

```mermaid
sequenceDiagram
    participant U as User/CLI
    participant CF as CliFrontend
    participant RCC as RestClusterClient
    participant D as Dispatcher
    participant JMR as JobManagerRunner
    participant JM as JobMaster
    participant SCH as DefaultScheduler
    participant TE as TaskExecutor
    participant T as Task

    U->>CF: flink run ...
    CF->>CF: parseAndRun/run/executeProgram
    CF->>RCC: submitJob(executionPlan)
    RCC->>D: REST submitJob
    D->>D: internalSubmitJob + persistAndRunJob
    D->>JMR: runJob(...)
    JMR->>JM: start JobMaster
    JM->>SCH: startSchedulingInternal
    SCH->>SCH: allocateSlotsAndDeploy
    SCH->>TE: submitTask(TaskDeploymentDescriptor)
    TE->>T: run/doRun
    T-->>TE: task status/ack
    TE-->>JM: execution update
    JM-->>D: job status/result
```

---

## 4. 分阶段源码链路说明

### 4.1 阶段 A：入口解析与程序封装

1. 用户执行 `flink run ...`。
2. `CliFrontend.parseAndRun(...)` 完成命令解析。
3. 进入 `CliFrontend.run(...)`，将命令参数转换为程序配置，构建 `PackagedProgram`。
4. `CliFrontend.executeProgram(...)` 调用客户端执行入口，转入具体部署目标（Standalone/YARN/K8s/Application）。

该阶段的核心产物是：

- 作业程序封装（`PackagedProgram`）
- 运行配置（`Configuration`）
- 最终可提交的逻辑执行计划（`ExecutionPlan`/`JobGraph` 语义）

### 4.2 阶段 B：客户端提交与资源上传

以 REST 路径为例：

1. `RestClusterClient.submitJob(...)` 构建 `JobSubmitRequestBody`。
2. 收集并上传依赖包、用户 Jar、分布式缓存文件等附件。
3. 将提交请求发送至 Dispatcher REST 端点。

这里完成了“**从本地程序描述到可在集群恢复/调度的提交请求**”的转换。

### 4.3 阶段 C：Dispatcher 接收与作业启动

1. `Dispatcher.submitJob(...)` 接收请求。
2. `internalSubmitJob(...)` 执行重复提交检查、状态冲突检查及串行化处理。
3. `persistAndRunJob(...)` 持久化作业元信息（高可用场景用于恢复）。
4. `runJob(...)` 创建并启动 `JobManagerRunner`，将作业交给 JobMaster 生命周期管理。

这一层是提交流程的“**控制平面入口**”。

### 4.4 阶段 D：JobMaster 调度与部署

1. `JobMaster.onStart()` 触发 `startJobExecution()`。
2. 启动 slot 相关服务并开始资源协同。
3. `DefaultScheduler.startSchedulingInternal()` 启动调度策略。
4. `DefaultScheduler.allocateSlotsAndDeploy(...)` 选择可部署 execution。
5. `DefaultExecutionDeployer.allocateSlotsAndDeploy(...)` 异步申请资源并 `deploy`。

这一阶段将拓扑中的 execution 顶点逐步推向可运行状态。

### 4.5 阶段 E：TaskExecutor 执行任务

1. `TaskExecutor.submitTask(...)` 接收 `TaskDeploymentDescriptor`。
2. 构建 `Task` 对象并启动执行线程。
3. `Task.run()/doRun()` 初始化 runtime 环境，实例化用户算子对应的 `TaskInvokable`。
4. 任务状态通过心跳/RPC 回传给 JobMaster，最终汇总到 Dispatcher 形成作业状态。

---

## 5. Application 模式与 Session 模式差异（提交视角）

- **Session 模式**
  - 提交发生在外部客户端（CLI/SDK）。
  - 集群通常已存在，作业以独立 Job 提交并共享集群资源池。
- **Application 模式**
  - 入口由 `ApplicationClusterDeployer` 创建应用集群。
  - `PackagedProgramApplication` 在应用集群内部执行用户 `main` 并触发作业提交。
  - 更强调“应用级隔离”与“应用生命周期绑定”。

---

## 6. 排障建议（按链路定位）

- **CLI 参数问题**：优先检查 `CliFrontend.parseAndRun/run` 参数解析与目标部署器选择。
- **提交失败/附件上传失败**：关注 `RestClusterClient.submitJob` 的请求构建与文件上传流程。
- **重复提交/作业未启动**：关注 `Dispatcher.internalSubmitJob` 与 `persistAndRunJob` 的条件判断。
- **资源不足导致无法部署**：关注 `DefaultScheduler.allocateSlotsAndDeploy` 与 `DefaultExecutionDeployer` 的资源分配日志。
- **Task 启动即失败**：关注 `TaskExecutor.submitTask`、`Task.doRun` 中类加载、依赖分发与 `TaskInvokable` 初始化异常。

---

## 7. 阅读源码建议路径

建议按下面顺序阅读，可最快建立完整心智模型：

1. `flink-clients/.../CliFrontend.java`
2. `flink-clients/.../program/rest/RestClusterClient.java`
3. `flink-runtime/.../dispatcher/Dispatcher.java`
4. `flink-runtime/.../jobmaster/JobMaster.java`
5. `flink-runtime/.../scheduler/DefaultScheduler.java`
6. `flink-runtime/.../scheduler/DefaultExecutionDeployer.java`
7. `flink-runtime/.../taskexecutor/TaskExecutor.java`
8. `flink-runtime/.../taskmanager/Task.java`

通过这条路径，可以把“提交控制链路”和“执行数据链路”的边界清晰分开：  
前者由 `CliFrontend/RestClusterClient/Dispatcher` 主导，后者由 `JobMaster/Scheduler/TaskExecutor/Task` 主导。

---

## 8. 附录：YARN / Kubernetes / Standalone 提交流程差异

本附录从“作业提交视角”对三种常见部署目标做对比，重点关注谁创建集群、请求先到哪里、以及失败排查优先级。

### 8.1 共同主干

无论目标平台如何变化，核心提交主干基本一致：

1. 客户端入口（CLI 或 Application）构建 `ExecutionPlan`。
2. 通过 `ClusterClient`（通常是 `RestClusterClient`）向 Dispatcher 发起提交。
3. `Dispatcher -> JobMaster -> Scheduler -> TaskExecutor` 完成调度与执行。

真正的差异主要发生在“**集群生命周期与资源管理**”这一层。

### 8.2 Standalone（自建集群）

- **集群形态**
  - 通常先手动启动 JobManager/TaskManager，属于常驻 Session 集群。
- **提交路径**
  - 客户端直连已存在的集群地址，提交流程最短。
- **关键特征**
  - 集群是否存在、是否健康，完全由运维或外部系统保证。
  - 作业提交时几乎不涉及“创建新集群”的额外流程。
- **排障优先级**
  - 先看 Dispatcher/JobMaster 是否可达，再看 TaskManager 资源与网络连通性。

### 8.3 YARN

- **集群形态**
  - 可以是 YARN Session（先有 Flink 集群）或 Per-Job/Application（提交时创建应用）。
- **提交路径（典型）**
  - 客户端通过 `YarnClusterDescriptor` 与 YARN RM 交互，启动或定位 Flink 集群。
  - 获取 JobManager/REST 地址后，再进入标准 `RestClusterClient -> Dispatcher` 主干。
- **关键特征**
  - 资源申请、容器分配由 YARN 决定，Flink 在其上运行。
  - 提交成功依赖 YARN 队列容量、容器启动、AM/TM 容器日志状态。
- **排障优先级**
  - 先查 YARN 应用状态（是否 ACCEPTED/RUNNING/FAILED），再查 Flink Dispatcher/JobMaster 日志。

### 8.4 Kubernetes

- **集群形态**
  - 支持 Session 与 Application 两种风格；Application 更常见（每个应用独立生命周期）。
- **提交路径（典型）**
  - 客户端通过 K8s 资源描述（Deployment/Pod/Service）创建或连接 Flink 集群入口。
  - 随后走 `RestClusterClient -> Dispatcher` 主干提交作业。
- **关键特征**
  - 资源调度由 K8s Scheduler 完成，Flink 组件以 Pod 形式运行。
  - 依赖镜像、RBAC、Service 暴露、命名空间配额等平台配置。
- **排障优先级**
  - 先查 Pod/Service/Event（拉镜像、调度失败、权限失败），再查 Flink 内部提交链路日志。

### 8.5 三者对比速览

- **谁负责底层资源调度**
  - Standalone：用户/运维自管。
  - YARN：YARN ResourceManager + NodeManager。
  - Kubernetes：K8s API Server + Scheduler + Kubelet。
- **提交前是否常见“创建集群”步骤**
  - Standalone：通常无（集群预先存在）。
  - YARN/K8s：常见（尤其 Application 模式）。
- **最先排查的外部系统**
  - Standalone：主机进程与网络。
  - YARN：YARN 应用与容器日志。
  - Kubernetes：Pod/Event/Service/RBAC 与镜像。

### 8.6 建议的源码对照切入点

若你需要对比阅读三种部署目标，建议在统一主干 (`CliFrontend -> RestClusterClient -> Dispatcher`) 之外，优先看这些平台入口类：

- YARN：`flink-yarn/.../YarnClusterDescriptor.java`
- Kubernetes：`flink-kubernetes` 模块内的 ClusterDescriptor 与入口组件
- Standalone：`flink-runtime` 与 `flink-clients` 中的 standalone 目标执行器与 descriptor

这样阅读时可以把“平台差异层”和“Flink 通用提交主干”拆开，避免在细节中混淆职责边界。
