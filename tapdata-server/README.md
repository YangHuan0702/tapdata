# tapdata-server

TapFlow 的 Spring Boot 后端负责流程版本、连接管理、预览校验、Flink 作业调度和监控。流程图以 JSONB 存储在 PostgreSQL 中，表结构由 Flyway 管理。

## 启动

按[项目快速启动](../README.md#快速启动)配置 PostgreSQL、kubeconfig 和 Kubernetes API 地址。开发联调使用 `SERVER_PORT=18080`。服务端默认配置见 [application.yml](src/main/resources/application.yml)。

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

数据连接通过 `GET /api/v1/connections` 查询，通过 `POST /api/v1/connections` 独立创建。配置字段包括 name、kind、host、port、database、username 和 password。测试阶段可以直接填写密码，接口查询连接列表时不会返回密码。旧的 credentialRef 字段仍可作为环境变量回退。通过 `GET /api/v1/connections/plugins` 获取已加载的连接器标识、地址类型和实时能力。流程节点在 graphDefinition 中通过 data.connectionId 引用连接。

文件连接也使用 connections 接口。kind 为 s3 时提交 bucket 和 region，为 local 时提交 rootDirectory（服务端绝对路径）。文件节点用 data.filePath 指定对象键或根目录内的相对路径，data.fileFormat 支持 CSV、JSONL、Parquet。


## 从草稿到运行

下表中的路径均相对于 `/api/v1`。对流程的操作使用流程 ID，对执行记录的操作使用执行 ID。

| 方法与路径 | 行为 |
| --- | --- |
| `GET /flows/summary` | 获取流程列表、发布资源和最近运行状态 |
| `GET /flows/{id}/history` | 查询版本摘要 |
| `POST /flows/{id}/snapshot` | 更新草稿并创建快照，可用 `expectedUpdatedAt` 检查冲突 |
| `POST /inspect/preview?focus=节点ID` | 后端读取上游，返回最多 50 行样本 |
| `POST /inspect/validate` | 后端校验流程与目标配置 |
| `GET /resource-defaults` | 查询默认作业资源和超时配置 |
| `POST /flows/{id}/publish?version=版本ID&minutes=0&start=true` | 发布指定版本并立即入队。手动批任务使用 0，正数表示定时间隔。实时任务另传 `streaming=true`，间隔必须为 0 |
| `POST /flows/{id}/run` | 运行当前发布版本。可传 `retry=执行ID` 重试原版本及资源配置 |
| `PUT /flows/{id}/pause?value=true` | 暂停后续调度 |
| `PUT /runs/{id}/stop` | 取消排队或请求停止当前作业 |

`POST /flows/{id}/submit` 与 `/run` 共用入队逻辑。调度器按并发限制为每次执行创建独立的 FlinkDeployment。运行包根据 `--flow-id`、`--version-id` 和 `--execution-id` 读取 `flow_version.graph_definition`。业务连接在运行时解析，旧连接的 `credentialRef` 需要在相应进程环境中可用。

## 运行与告警接口

| 方法与路径 | 用途 |
| --- | --- |
| `GET /monitor` | 查询运行、排队、近 24 小时结果和告警统计 |
| `GET /runs?flow=流程ID` | 查询最近 250 次执行，可改用 `executionId` 定位单次执行 |
| `GET /runs/{id}/events` | 查询执行事件 |
| `GET /runs/{id}/pod-logs` | 查询已采集的容器日志 |
| `GET /runs/{id}/samples` | 查询最近 120 个指标样本，按时间倒序排列 |
| `GET /alerts?status=pending` | 查询待处理告警，另支持 `ack` 和 `resolved` |
| `PUT /alerts/{id}/ack` | 使用告警 ID 确认告警 |

构建运行镜像、接入插件、配置检查点和 Webhook 见[运行手册](STREAMING.md)。
