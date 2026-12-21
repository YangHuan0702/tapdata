# tapdata-server

TapFlow 后端基础工程，使用 Java 21、Spring Boot、MyBatis-Plus、Gradle 和 PostgreSQL。当前提供流程草稿管理与不可变版本快照 API。流程图定义以 JSONB 保存，运行状态和部署资源暂未接入。

## 启动

当前开发环境已准备好 PostgreSQL 数据库和应用账号。默认连接为 `localhost:5432/tapdata`，账号密码为 `tapdata/tapdata`，仅供本地开发使用。其他环境可通过 `DB_URL`、`DB_USERNAME`、`DB_PASSWORD` 覆盖配置。在本目录运行：

```bash
gradle bootRun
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
