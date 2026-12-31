# 发布和运行

在可信构建环境用 Java 21 执行 `gradle test bootJar :tapdata-run:stageRunner`，使用 tapdata-run 目录及其 Dockerfile 构建并发布 `124.222.172.18/halo/tapdata-run:0.4.0`。先发布镜像，再更新后端和前端。检查服务的 KUBERNETES_IMAGE 覆盖项。0.3.0 镜像缺少检查点上报和并行度参数支持，会产生误报。后端启动时 Flyway V11 升级现有 PostgreSQL，旧发布保持批量模式。运行包仍需能从集群访问元数据库和业务库。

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

## 连接器插件

服务端和运行包通过 Java ServiceLoader 发现连接器。将受信任的 Java 17 插件 JAR 和所需依赖放入 `tapdata-server/plugins/`，再构建后端和运行镜像。依赖中不要重复打包引擎接口或 Flink。两边使用相同版本。插件随进程启动加载，更新后重新构建部署。插件具有应用进程权限。

1. 实现 `com.tapdata.engine.Connector`，提供公开无参构造器。在 JAR 内 `META-INF/services/com.tapdata.engine.Connector` 中逐行写入实现类全名。实现连接测试、元数据、读、写及目标校验。JDBC 可继承 `JdbcConnector` 并提供 URL 和方言。仅当支持引擎通用游标和事务插入时才启用 `chunkedJdbc()`，否则使用插件自己的读写。
2. `Info` 定义唯一小写标识、展示名、端口、实时源、实时目标、实时递增列要求、地址类型、源并行能力和增量能力。标识以字母开头，最多 20 个字符。地址类型支持 DATABASE、TOPIC、LOCAL、BUCKET。前端从 `GET /api/v1/connections/plugins` 生成目录和表单。新的地址结构需要扩展连接模型。
3. 实时插件另实现 `com.tapdata.run.stream.StreamConnector` 并在 `META-INF/services/com.tapdata.run.stream.StreamConnector` 注册，使用相同 kind。按声明实现 source 或 target。并行源需按分区分配数据、保持同一主键的事件顺序并支持检查点。运行镜像缺少对应插件时会报错。

## 发布资源

发布弹窗可配置每个流程的资源。JM 内存 384–768 MiB，TM 内存 256–1024 MiB，步长 32 MiB。每个进程 CPU 250–2000 毫核，TM 每个 1–4 Slot。内置 Kafka 实时源可选 1–8 并行度，TM 数量按并行度除以 Slot 向上取整，最多 4 个。其他内置源、转换、目标均单并行。增加 Slot 会共享 TM 内存。建议先用默认值，再根据分区数和实际负载调整。

`KUBERNETES_JOB_MANAGER_MEMORY` 和 `KUBERNETES_TASK_MANAGER_MEMORY` 分别默认 384m 和 256m。新发布保存资源快照，手动和定时运行使用发布配置，失败重试使用原执行快照。调整运行中的作业需要停止并重新发布运行。配置不会自动扩缩容。

## 监控与告警

首页展示运行和排队数量、待处理及严重告警数、近 24 小时成功和失败数量。打开执行日志，展开“资源与吞吐”查看配置、最近集群观察时间、输入时间、检查点和吞吐趋势。后台每 15 秒采样，保留 24 小时，界面展示最近 120 个点。源和目标指标按上报周期更新，短任务可能没有足够样本计算速率。重启、计数回退时跳过该区间。

| 规则 | 默认触发条件 |
|---|---|
| QUEUE | 排队超过 300 秒，发布时可设 30–86400 秒 |
| START / STOP | 启动或恢复超过 60 秒，停止超过 120 秒。启动失败超时可设 30–3600 秒 |
| REMOTE | 运行或停止时超过 60 秒未能获取远端状态 |
| CHECKPOINT | 实时运行超过 120 秒未收到成功检查点 |
| IDLE | 默认关闭，可设 90–86400 秒无输入 |
| RESTART / FAILED | 观测到重启或执行失败 |

告警按执行和规则去重。确认后停止后续通知。临时异常恢复后自动关闭，再次触发生成新记录。失败告警保留供确认。已恢复和已确认各显示最近 500 条。平台停止期间无法采样和发送通知。

可选设置 `TAPDATA_ALERT_WEBHOOK` 为 HTTPS 地址。新告警以 JSON POST 发送 id、execution_id、code、severity、message、opened_at。接收端按 id 去重并返回 2xx。每轮最多取 8 条，单次超时 5 秒，失败后依次等待 1、2、3、4 分钟，最多尝试 5 次。历史迁移的失败记录不补发。未配置时仅站内告警。

本地 PostgreSQL 集成测试需显式设置 `TAPDATA_TEST_POSTGRES=true` 和 `DB_PASSWORD`，账号由 `DB_USERNAME` 指定，默认 tapdata。测试仅连接本机 5432 的 tapdata 库，在事务内创建随机 schema，执行迁移和接口检查后回滚。切换环境时使用 `gradle test --rerun-tasks` 避免命中缓存。
