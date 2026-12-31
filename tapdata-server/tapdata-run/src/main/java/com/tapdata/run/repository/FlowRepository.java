package com.tapdata.run.repository;

import com.tapdata.engine.Connection;
import com.tapdata.engine.LogSanitizer;
import com.tapdata.run.config.DatabaseConfig;
import com.tapdata.run.config.RunOptions;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.sql.SQLException;
import java.util.Map;

public final class FlowRepository {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final RunOptions options;
    private final DatabaseConfig database = DatabaseConfig.load();

    public FlowRepository(RunOptions options) {
        this.options = options;
    }

    private java.sql.Connection open() throws SQLException {
        return database.open();
    }

    public JsonNode loadGraph() throws SQLException {
        return query("""
                SELECT v.graph_definition FROM flow_version v JOIN execution e
                  ON v.id=e.version_id AND v.flow_id=e.flow_id
                WHERE v.flow_id=? AND v.id=? AND e.id=? AND e.state='RUNNING' AND e.streaming=?::boolean
                """, options.flowId(), options.versionId(), options.executionId(), Boolean.toString(options.streaming()));
    }

    public Connection connection(String id) throws SQLException {
        var config = query("""
                SELECT row_to_json(c) FROM (SELECT id,name,kind,host,port,database_name AS database,
                username,password,credential_ref AS "credentialRef",bucket,region,root_directory AS "rootDirectory"
                FROM data_connection WHERE id=?) c
                """, id);
        return JSON.treeToValue(config, Connection.class);
    }

    public Object cursor(String node) throws SQLException {
        var cursor = query("""
                SELECT coalesce((SELECT detail->'cursors' FROM execution WHERE version_id=?
                  AND state='SUCCESS' AND detail->'cursors' IS NOT NULL ORDER BY finished_at DESC LIMIT 1),'{}')
                """, options.versionId()).get(node);
        return cursor == null ? null : cursor.asLong();
    }

    private JsonNode query(String sql, String... args) throws SQLException {
        try (var db = open(); var ps = db.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) ps.setString(i + 1, args[i]);
            try (var rs = ps.executeQuery()) {
                if (!rs.next()) throw new SQLException("执行版本或数据连接不存在，或任务已停止");
                return JSON.readTree(rs.getString(1));
            }
        }
    }

    public void progress(String message) {
        System.out.printf("executionId=%s %s%n", options.executionId(), message);
        try (var db = open(); var ps = db.prepareStatement("""
                INSERT INTO execution_event(execution_id,message)
                SELECT id,? FROM execution WHERE id=? AND state='RUNNING'
                """)) {
            ps.setString(1, message);
            ps.setString(2, options.executionId());
            ps.executeUpdate();
        } catch (SQLException failure) {
            System.err.printf("executionId=%s 无法写入进度 SQLState=%s %s%n",
                    options.executionId(), failure.getSQLState(), LogSanitizer.clean(failure.toString()));
        }
    }

    public void recordFailure(String stage, Exception error) {
        var trace = new java.io.StringWriter();
        error.printStackTrace(new java.io.PrintWriter(trace));
        String message = LogSanitizer.clean(stage + " 失败 · " + error);
        String stack = LogSanitizer.clean(trace.toString());
        System.err.printf("executionId=%s %s%n%s%n", options.executionId(), message, stack);
        // Keep the original node exception if execute() later throws a wrapper.
        try (var db = open(); var ps = db.prepareStatement("""
                UPDATE execution SET detail=coalesce(detail,'{}') || ?::jsonb
                WHERE id=? AND state='RUNNING' AND detail->>'trace' IS NULL
                """)) {
            ps.setString(1, JSON.writeValueAsString(Map.of("error", message,
                    "trace", stack.substring(0, Math.min(20000, stack.length())))));
            ps.setString(2, options.executionId());
            if (ps.executeUpdate() == 1) progress(stage + " 失败，请查看异常堆栈");
        } catch (Exception reporting) {
            error.addSuppressed(reporting);
        }
    }

    private static final System.Logger LOG = System.getLogger(FlowRepository.class.getName());

    public boolean streamMetrics(String node, Map<String,Object> metrics) {
        try {
            record(node,metrics,null);
            return true;
        } catch (SQLException e) {
            LOG.log(System.Logger.Level.WARNING,"实时指标上报失败，下一周期重试",e);
            return false;
        }
    }

    public void checkpoint(long checkpointId) {
        try (var db=open(); var ps=db.prepareStatement("""
            UPDATE execution SET checkpoint_at=now(), checkpoint_id=?
            WHERE id=? AND state='RUNNING'
            """)) {
            ps.setLong(1,checkpointId);
            ps.setString(2,options.executionId());
            ps.executeUpdate();
        } catch (SQLException e) {
            LOG.log(System.Logger.Level.WARNING,"Checkpoint 完成时间上报失败",e);
        }
    }

    public void record(String node, Map<String, Object> metrics, Object cursor) throws SQLException {
        try (var db = open(); var ps = db.prepareStatement("""
                UPDATE execution SET input_at=CASE WHEN ? THEN now() ELSE input_at END,
                detail=coalesce(detail,'{}') || jsonb_build_object(
                  'metrics',coalesce(detail->'metrics','{}') || ?::jsonb,
                  'cursors',coalesce(detail->'cursors','{}') || ?::jsonb)
                WHERE id=? AND state='RUNNING'
                """)) {
            ps.setBoolean(1,"数据源".equals(metrics.get("role")));
            ps.setString(2, JSON.writeValueAsString(Map.of(node, metrics)));
            ps.setString(3, cursor == null ? "{}" : JSON.writeValueAsString(Map.of(node, cursor)));
            ps.setString(4, options.executionId());
            if (ps.executeUpdate() != 1) throw new SQLException("任务已停止");
        }
    }
}
