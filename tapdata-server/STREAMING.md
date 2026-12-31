# 发布和运行

在可信构建环境用 Java 21 执行 `gradle test bootJar :tapdata-run:stageRunner`，使用 tapdata-run 目录及其 Dockerfile 构建并发布 `124.222.172.18/halo/tapdata-run:0.3.0`。先发布镜像，再更新后端和前端。检查服务的 KUBERNETES_IMAGE 覆盖项。旧镜像会忽略实时参数。后端启动时 Flyway V10 升级现有 PostgreSQL，旧发布保持批量模式。运行包仍需能从集群访问元数据库和业务库。

## 实时同步

在画布选择一个源，可连接多个独立目标。在发布弹窗选实时同步，发布并运行。暂停只禁止新提交，停止在执行记录中操作，会删除部署。默认总并发 1，常驻流会占用唯一名额。KUBERNETES_MAX_CONCURRENT_JOBS 控制总量，KUBERNETES_MAX_STREAMS 控制实时子限额。TaskManager 默认 256 MiB，CDC 快照若内存不足可选 320 或 384 MiB。KUBERNETES_STARTUP_TIMEOUT_SECONDS 默认 300，适用于 Operator 能正常回报但尚未运行的作业。

| 来源 | 条件与行为 |
|---|---|
| MySQL | 选择当前库的主键表，清空增量列和 SQL。开启 ROW binlog 和 FULL 行镜像，账号需快照读取与复制权限。先快照再跟踪增删改。复制 server ID 由流程 ID 派生，需确保集群内唯一。 |
| Kafka | Topic 的值须是非空 JSON 对象。以版本和节点作为消费组，优先使用已提交位置，首次从最早可用消息开始。消息按目标主键写入。 |
| PostgreSQL | 仅支持按提交顺序严格递增且唯一、非空的整数列。空闲时每两秒查一次。乱序提交可能漏行，不捕获更新和删除。 |

目标须是预建的 MySQL 或 PostgreSQL 主键表。使用独立目标表，避免源和目标通过不同连接指向同一张表。映射须完整保留唯一主键，避免多个分支写入同一主键。过滤前后镜像分别计算，退出过滤条件和源删除都会删除对应目标行。MySQL 避免使用额外唯一约束。字段变更需重新核对映射。实时作业不接受批内去重。

每 64 行或 500 ms 写入，Checkpoint 屏障前也会刷出。目标按主键执行 upsert 和 delete，每个目标独立提交，允许重放。没有跨目标原子性。每 30 秒 Checkpoint，失败间隔 10 秒重试最多 3 次。默认 Checkpoint 在 JobManager 内，KUBERNETES_CHECKPOINT_DIR 可指定所有 Pod 可访问且已有文件系统插件的持久存储 URI。手动重试和重新发布会创建新应用，不自动恢复先前应用状态。MySQL 和 PostgreSQL 会重读当前表，不能自动补偿停机期间的删除。Kafka 依赖组位点保留。生产切换前请核对目标表。

执行详情展示当前尝试的累计指标。Flink Web UI 只读入口通过后端 kubeconfig 访问命名空间内的 services/proxy，需要 get 权限，REST 服务端口名为 rest。只向可信用户开放管理端。保留期结束后停止代理。异常任务沿用告警列表与确认机制。

## 批处理

MySQL、MariaDB、PostgreSQL 之间不含合流和批内去重的普通流程每批传输 128 行，在每个目标输入结束时提交。沿用单次最多 10 万行限制。批处理是追加，失败重试前核对目标。包含文件、对象存储、Kafka、ClickHouse、合流或批内去重的批作业继续使用原集合路径，注意内存限制。
