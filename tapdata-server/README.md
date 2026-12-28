# tapdata-server

TapFlow 后端基础工程，使用 Java 21、Spring Boot、MyBatis-Plus、Gradle 和 PostgreSQL。提供流程草稿、版本、连接管理及批处理执行 API。流程图以 JSONB 保存，发布、调度、执行及告警状态保存在 PostgreSQL。

## 启动

当前开发环境已准备好 PostgreSQL 数据库和应用账号。默认连接为 `localhost:5432/tapdata`，账号密码为 `tapdata/tapdata`，仅供本地开发使用。其他环境可通过 `DB_URL`、`DB_USERNAME`、`DB_PASSWORD` 覆盖配置。在本目录运行：

```bash
mkdir -p /tmp/tapflow-data
TAP_FILE_ROOTS=/tmp/tapflow-data TAP_ENDPOINTS=127.0.0.1:5432,localhost:5432 SERVER_PORT=18080 gradle bootRun
```

需要支持 Spring Boot 4 的 Gradle 版本（Gradle 8.14 或更新的 9.x），以及本机 Java 21。

已在当前 Docker PostgreSQL 容器 `aoker-postgres` 中创建独立的 `tapdata` 数据库和同名应用账号，默认连接配置可直接使用。Flyway 会在应用首次启动时创建数据表。也可以通过 `SERVER_PORT` 设置 HTTP 端口，默认为 `8080`。当前工作区的 8080 端口由其他服务占用，联调时请使用 `SERVER_PORT=18080`。

## API

- `GET /api/v1/flows`：查询流程
- `POST /api/v1/flows`：创建流程
- `GET /api/v1/flows/{flowId}`：查询流程详情
- `PUT /api/v1/flows/{flowId}`：更新流程草稿
- `GET /api/v1/flows/{flowId}/versions`：查询版本
- `POST /api/v1/flows/{flowId}/versions`：从当前草稿创建不可变版本
- `GET /api/v1/flows/{flowId}/versions/{versionId}`：查询指定版本

创建或更新流程请求示例：

```json
{
  "name": "订单实时同步",
  "description": "MySQL CDC 到 PostgreSQL",
  "graphDefinition": {
    "schemaVersion": 1,
    "nodes": [],
    "edges": []
  }
}
```

版本创建可选请求体 `{"createdBy":"operator"}`。返回的 `specHash` 是该版本流程图 JSON 的 SHA-256。

数据连接通过 `GET /api/v1/connections` 查询，通过 `POST /api/v1/connections` 独立创建。配置字段包括 name、kind、host、port、database、username 和 password。测试阶段可以直接填写密码，接口查询连接列表时不会返回密码。旧的 credentialRef 字段仍可作为环境变量回退。kind 支持 mysql、postgres、warehouse（ClickHouse）和 kafka。流程节点在 graphDefinition 中通过 data.connectionId 引用连接。

文件连接也使用 connections 接口。kind 为 s3 时提交 bucket 和 region，为 local 时提交 rootDirectory（服务端绝对路径）。文件节点用 data.filePath 指定对象键或根目录内的相对路径，data.fileFormat 支持 CSV、JSONL、Parquet。


## 执行环境

Java 执行引擎在 Spring Boot 进程内运行。数据库连接使用 JDBC，CSV、JSONL 和本地文件使用 Java 标准库。使用下面的环境变量限定服务端资源，列表均用英文逗号分隔。当前默认关闭白名单卡控，设置 TAP_ENFORCE_ALLOWLIST=true 后启用。

| 变量 | 示例 | 用途 |
| --- | --- | --- |
| TAP_FILE_ROOTS | /srv/import,/srv/export | 允许的根目录，子目录也可以注册 |
| TAP_ENDPOINTS | db.internal:5432,broker:9092 | 数据库和 Kafka 引导地址，未列出的地址会被拒绝 |
| TAP_CREDENTIALS | ORDER_READ_PASSWORD | 允许 credentialRef 引用的环境变量名，密码由运行环境注入 |
| TAP_BUCKETS | team-data | 允许的 S3 Bucket，使用运行环境身份 |
| TAP_ENFORCE_ALLOWLIST | false | 设置为 true 后启用上述地址、Bucket、目录和凭据白名单 |

数据源和目标使用对应连接的权限。自定义查询使用单条 SELECT，数据库源建议采用只读账号。Kafka 支持无认证或 SASL_SSL PLAIN，消息值采用 JSON 对象。运行环境需限制工作台访问范围，当前接口沿用项目的单工作区模式。

## 任务语义

- GET /api/v1/flows/summary 读取列表，GET /api/v1/flows/{id}/history 返回版本摘要。PUT 草稿和 POST /api/v1/flows/{id}/snapshot 可携带 expectedUpdatedAt 检测冲突，快照保存同时更新草稿。恢复指定版本时服务端先创建备份。
- POST /api/v1/inspect/preview?focus=节点ID 读取上游并返回最多 50 行样本，validate 校验整图。每次预览或校验最多运行 45 秒。字段表达式采用 SQLite 标量表达式，文本常量用单引号，列名用双引号。CSV 字段默认是字符串，可用 CAST(amount AS REAL) 转换。
- POST /api/v1/flows/{id}/publish?version=版本ID&minutes=0&start=true 校验快照并发布。0 表示手动，其他值表示固定分钟间隔。start=true 同事务入队。PUT /api/v1/flows/{id}/pause?value=true 暂停后续调度。GET /api/v1/runs 查询最近 250 次执行，alerts=true 查询待确认失败。执行中可请求停止，失败可手动重试。
- 单次任务上限 10 分钟，单个输入文件最多 64 MiB，单节点最多 10 万行。单进程服务最多并行两条流程，同一流程串行。运行时读取发布版本与当前连接配置。关系库增量字段要求唯一、递增、非空整数，每次取一个批次，仅成功后推进该版本的游标。新版本从头读取。其余来源全量读取，Kafka 每次从最早可用消息开始，适合有界数据。多上游按节点 ID 顺序合并。
- 数据库和 Kafka 追加写入。文件目标以覆盖方式输出，空结果保留原文件并报告失败。增量模式使用追加目标。写入事务范围限于单个支持事务的数据库目标。停止或重试前请核对已写入的目标，跨目标、分批写入和外部消息可能产生部分结果或重复记录。
- Java 执行引擎支持 PostgreSQL、MySQL、ClickHouse、Kafka、S3、local 文件、CSV、JSONL 和 Parquet。

## Flink 作业提交

`POST /api/v1/flows/{flowId}/submit` 会创建或替换对应的 `FlinkDeployment`。服务端将 `flowId` 作为 `--flow-id` 参数传入 `tapdata-run` 基础 JAR。`tapdata-run` 启动后从 PostgreSQL 的 `flow.graph_definition` 读取流程图，按拓扑顺序构建 `StreamExecutionEnvironment`，最后调用 `execute`。

Flink 作业镜像和 JAR 路径可通过以下配置覆盖：

```yaml
KUBERNETES_IMAGE=tapdata-run:latest
KUBERNETES_JAR_URI=local:///opt/flink/usrlib/tapdata-run-0.1.0.jar
KUBERNETES_NAMESPACE=halosky
```
