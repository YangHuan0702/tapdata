<div align="center">
  <img src="tap-web/public/favicon.svg" width="64" alt="">
  <h1>TapFlow · 数据流工作台</h1>
  <p>在画布上编排数据流，在 Kubernetes 上用 Apache Flink 执行批量与实时同步。</p>
  <p><strong>React 19 · Spring Boot 4 · PostgreSQL · Flink 1.20.1 · Flink Kubernetes Operator</strong></p>
</div>

[快速启动](#快速启动) · [第一条数据流](#第一条数据流) · [连接器](#连接器) · [部署与运维](#部署与运维) · [开发指南](#开发指南)

TapFlow 把数据连接、流程编排、版本发布和运行监控放在同一个工作台里。你可以先在画布上预览几行数据，检查字段映射，再把同一张图发布为定时批任务或持续运行的实时作业。

例如，把 MySQL 订单表同步到 PostgreSQL 时，可以在中间加一个过滤节点去掉无效订单，再用字段映射统一列名。选择实时模式后，作业先读取快照，再跟踪 binlog 中的新增、更新和删除。目标表需要预先建好，映射时要保留主键。

## 一张图如何变成 Flink 作业

```mermaid
flowchart LR
    UI["TapFlow 画布"] -->|保存、发布、运行| API["Spring Boot 后端"]
    API <-->|版本、连接、执行记录| DB[("PostgreSQL 元数据库")]
    API -->|创建 FlinkDeployment| K8S["Kubernetes API"]
    subgraph Cluster["远端 Kubernetes 集群"]
        K8S --> OP["Flink Kubernetes Operator"]
        OP -->|启动应用| RUN["tapdata-run · Flink 作业"]
    end
    RUN <-->|读取发布版本、回写进度| DB
    SRC["数据源"] --> RUN --> DST["数据目标"]
```

- **编辑与预览**由后端直接完成。连接测试、样本读取和配置校验不需要启动 Flink 作业。
- **发布**锁定流程版本和资源配置。选择「发布并运行」时，后端还会创建一条待调度的执行记录。
- **执行**时，调度器把流程、版本和执行记录的 ID 传给通用运行镜像。运行包读取指定版本的图和当前连接配置，构建 `StreamExecutionEnvironment` 并调用 `execute()`。修改草稿不会改变已发布版本。
- **监控**由后端同步 Operator 状态和容器日志，运行包回写节点指标、检查点和异常。每次执行都有独立记录，可以从告警直接打开对应日志。

## 快速启动

准备 JDK 21、Gradle 9、Node.js 22、npm 和一个已有的 PostgreSQL 数据库。仓库没有 Gradle Wrapper。以下命令从仓库根目录开始，在两个终端分别运行。

### 1. 启动后端

准备好 `tapdata` 库和具有建表权限的应用账号。Flyway 会在启动时自动执行迁移。**后端启动时就会读取 kubeconfig**，即使只用画布也要提供可读的有效文件。建议使用独立的开发库，避免调度器接管已有的定时任务。

```bash
cd tapdata-server
export DB_URL='jdbc:postgresql://localhost:5432/tapdata'
export DB_USERNAME='tapdata'
read -rsp 'PostgreSQL 密码: ' DB_PASSWORD && echo
export DB_PASSWORD
export SERVER_PORT=18080
export KUBERNETES_KUBECONFIG="$HOME/.kube/config"
export KUBERNETES_MASTER_URL="$(kubectl --kubeconfig="$KUBERNETES_KUBECONFIG" config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
gradle bootRun
```

上面的命令使用 `kubectl` 读取当前上下文。没有安装时，可以手动将 `KUBERNETES_MASTER_URL` 设为该集群的 HTTPS API 地址，主机名和端口需与 kubeconfig 一致。

### 2. 启动前端

```bash
curl -fsS http://localhost:18080/api/v1/connections/plugins
cd tap-web
npm ci
npm run dev
```

第一条命令应返回连接器列表。打开 Vite 输出的地址，通常是 `http://localhost:5173`。开发服务器监听 `0.0.0.0`，远程访问时使用服务器地址和实际端口，只向可信网络开放。

Vite 将 `/tapflow-api/v1` 转发到 `http://localhost:18080/api/v1`。后端默认端口为 8080，上面的 `SERVER_PORT` 用于对齐开发代理。生产部署请配置相同的反向代理，或在构建前设置 `VITE_API_BASE_URL`，包含 `/api/v1`。

## 第一条数据流

用两行 PostgreSQL 数据验证从读取到写入的完整链路。**前 3 步可以只做预览**。正式运行前请完成[部署与运维](#部署与运维)中的集群准备。

1. 在独立的测试业务库中执行以下 SQL。示例使用两张新表，避免写入已有业务表。

   ```sql
   CREATE TABLE public.tapflow_orders (
       id bigint PRIMARY KEY,
       amount numeric(12, 2) NOT NULL
   );
   CREATE TABLE public.tapflow_orders_copy (
       id bigint PRIMARY KEY,
       amount numeric(12, 2) NOT NULL
   );
   INSERT INTO public.tapflow_orders VALUES (1, 19.90), (2, 30.00);
   ```

2. 打开「数据连接」，新建 PostgreSQL 连接，填写业务库地址和账号，测试通过后保存。地址必须能从后端和 Flink Pod 访问，Pod 内的 `localhost` 指向 Pod 自身。
3. 打开「数据流 → 新建数据流」，将该连接分别作为数据源和数据目标拖入画布。源表选 `public.tapflow_orders`，目标表选 `public.tapflow_orders_copy`。连接两个节点，在源节点选择「预览数据」，应能看到两行记录。
4. 点击「校验」，再选「发布并运行 → 批量同步」，定时间隔填 0。在「运行监控」打开执行日志，等待状态变为成功。
5. 在测试库验证结果。

   ```sql
   SELECT count(*) AS rows_written, sum(amount) AS total
   FROM public.tapflow_orders_copy;
   -- 预期为 2 行，合计 49.90
   ```

批量模式默认追加写入，重复执行这个示例会遇到主键冲突。想继续测试实时同步，可以把源的增量列设为 `id`，改用实时模式发布并运行，再插入一条 ID 为 3 的记录。PostgreSQL 源按递增列轮询，只能跟踪新增行。

## 连接器

| 内置连接器 | 批量读写 | 实时读取 | 实时写入 |
| --- | :---: | --- | --- |
| MySQL | ✓ | 初始快照 + binlog CDC | 按主键更新、插入和删除 |
| PostgreSQL | ✓ | 唯一递增整数列轮询 | 按主键更新、插入和删除 |
| Kafka | ✓ | 持续消费 JSON 对象，可并行 | — |
| MariaDB、ClickHouse | ✓ | — | — |
| 本地文件、Amazon S3 | ✓ | — | — |

文件支持 CSV、JSONL 和 Parquet。本地连接记录根目录，节点填写相对路径。例如，连接根目录为 `/data/orders`，目标路径为 `daily/result.csv`。后端和远端 Flink Pod 要能访问同一份存储，且目标目录必须可写。

实时任务支持一个源和多个目标。各目标独立提交，故障恢复可能重放数据。手动重试会创建新的 Flink 应用。切换版本或重试前，先核对目标表及消费位点。详见[实时同步与恢复语义](tapdata-server/STREAMING.md#实时同步)。

## 部署与运维

### 准备远端集群

1. 确认集群已安装 Flink Kubernetes Operator 和 `FlinkDeployment` CRD，Operator 监听目标命名空间。默认使用 `halosky` 和作业服务账号 `flink`，可参考[作业 RBAC 清单](tapdata-server/deploy/flink-job-rbac.yaml)。
2. 后端 kubeconfig 身份需要创建、读取和删除 `FlinkDeployment` 的权限。采集日志需要列出 Pod 和读取 `pods/log`，代理 Flink Web UI 需要读取 `services/proxy`。后端身份与作业服务账号分开授权。
3. 确认运行包能访问与后端相同的元数据库。运行包独立读取 [application.yaml](tapdata-server/tapdata-run/src/main/resources/tapdata-run/application.yaml)，支持在作业环境中用 `DB_URL`、`DB_USERNAME` 和 `DB_PASSWORD` 覆盖。后端进程的环境变量不会自动传到 Pod。
4. 在可信环境构建运行包并发布到集群可拉取的镜像仓库。将下面的示例地址替换为自己的仓库。

```bash
cd tapdata-server
gradle test bootJar :tapdata-run:stageRunner
export KUBERNETES_IMAGE='registry.example.com/team/tapdata-run:0.4.0'
docker build -t "$KUBERNETES_IMAGE" tapdata-run
docker push "$KUBERNETES_IMAGE"
```

将同一个 `KUBERNETES_IMAGE` 配置到后端服务环境，再部署后端和前端。镜像名不带协议前缀。自建仓库的证书、拉取凭据和 HTTP 支持由集群节点的容器运行时配置。

> **部署前检查**　当前项目支持直接保存连接密码。请限制工作台、元数据库、备份和镜像仓库的访问范围。不要把真实凭据提交到仓库或打入可公开下载的镜像。

### 资源与监控

默认每个作业使用 384 MiB 的 JobManager 和一个 256 MiB 的 TaskManager。发布时可调整内存、CPU、Slot、源并行度和告警阈值。默认总并发为 1，持续运行的实时流会占用这个名额。「暂停」阻止后续调度，结束当前作业要在「运行监控」选择「停止」。

| 现象 | 优先检查 |
| --- | --- |
| 画布能预览，运行后一直排队 | 检查已有常驻任务和 `KUBERNETES_MAX_CONCURRENT_JOBS`，再查看执行日志中的提交阶段 |
| 已提交但没有 Pod | 查看目标命名空间的 FlinkDeployment 状态、Operator 事件和作业 ServiceAccount |
| Pod 无法调度或申请不到 Slot | 检查节点剩余资源、TaskManager 启动日志和并行度，确认可用 Slot 足够 |
| 批任务结束后找不到 Web UI | 成功任务默认保留 5 分钟，之后可在执行记录查看已采集的日志 |
| 实时流没有新增数据 | 展开「资源与吞吐」，对照输入时间和最近检查点，检查源端是否有符合条件的新数据 |

[运行手册](tapdata-server/STREAMING.md)列出了资源范围、检查点存储、告警规则和 HTTPS Webhook 重试策略。

## 开发指南

| 目录 | 职责 |
| --- | --- |
| [tap-web](tap-web) | React、TypeScript、React Flow 画布与运维界面 |
| [tapdata-server](tapdata-server) | Spring Boot API、版本管理、调度、日志与告警 |
| [engine](tapdata-server/src/main/java/com/tapdata/engine) | 后端预览与 Flink 作业共用的 Java 连接器接口和数据处理逻辑 |
| [tapdata-run](tapdata-server/tapdata-run) | 解析发布版本、构建 Flink 执行图、读写数据和上报进度 |
| [db/migration](tapdata-server/src/main/resources/db/migration) | Flyway 数据库迁移脚本 |

```bash
# 从仓库根目录分别构建
(cd tap-web && npm ci && npm run build)
(cd tapdata-server && gradle test bootJar :tapdata-run:stageRunner)
```

新增连接器时，从 [Connector](tapdata-server/src/main/java/com/tapdata/engine/Connector.java) 开始。实时读写还需实现 [StreamConnector](tapdata-server/tapdata-run/src/main/java/com/tapdata/run/stream/StreamConnector.java)。前端通过插件目录发现能力，服务端和运行包通过 Java SPI 加载实现。具体步骤见[插件接入说明](tapdata-server/STREAMING.md#连接器插件)。
