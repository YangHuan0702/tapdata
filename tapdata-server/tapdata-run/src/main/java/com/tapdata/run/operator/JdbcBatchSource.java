package com.tapdata.run.operator;

import com.tapdata.engine.NodeEngine;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import tools.jackson.databind.ObjectMapper;
import java.util.*;
import java.sql.*;

/** Cursor-backed bounded source. Keep one last (possibly empty) chunk for downstream validation. */
public final class JdbcBatchSource extends RichSourceFunction<List<Map<String,Object>>> {
    private final FlowNode node;
    private final RunOptions options;
    private volatile boolean running = true;
    private transient volatile PreparedStatement active;

    public JdbcBatchSource(FlowNode node, RunOptions options) {
        this.node = node;
        this.options = options;
    }

    public static boolean supports(FlowPlan plan) {
        for (var n : plan.nodes()) {
            if (n.parents().size()>1) return false;
            var config = new ObjectMapper().readTree(n.configuration());
            if ("数据处理".equals(n.category())) {
                for (var rule : config.path("rules"))
                    if ("deduplicate".equals(rule.path("operation").asText())) return false;
            } else if (!com.tapdata.engine.Connectors.get(n.kind()).chunkedJdbc()) return false;
        }
        return true;
    }

    public void cancel() {
        running = false;
        var ps = active;
        if (ps!=null) try { ps.cancel(); } catch (SQLException ignored) {}
    }

    public void run(SourceContext<List<Map<String,Object>>> ctx) throws Exception {
        var repo = new FlowRepository(options);
        var json = new ObjectMapper();
        var engine = new NodeEngine(json);
        var data = json.readTree(node.configuration());
        String label = data.path("label").asText(node.id());
        long start = System.nanoTime();
        repo.progress(label+" 开始游标读取");
        try {
            var c = repo.connection(data.path("connectionId").asText());
            String increment = data.path("increment").asText("");
            Object cursor = increment.isBlank() ? null : repo.cursor(node.id());
            String sql = data.path("query").asText("");
            if (sql.isBlank()) sql = "SELECT * FROM "+engine.identifier(data.path("table").asText(),c.kind());
            sql = "SELECT * FROM ("+sql+") AS sample_data";
            int limit = 100000;
            if (!increment.isBlank()) {
                String column = engine.identifier(increment,c.kind());
                if (cursor!=null) sql += " WHERE "+column+" > "+Long.parseLong(cursor.toString());
                sql += " ORDER BY "+column;
                limit = data.path("batch").asInt(1000);
            }
            int timeout = data.path("timeout").asInt(30);
            int count = 0;
            try (var db=engine.open(c,timeout,true)) {
                db.setAutoCommit(false);
                try (var ps=db.prepareStatement(sql,ResultSet.TYPE_FORWARD_ONLY,ResultSet.CONCUR_READ_ONLY)) {
                    active=ps;
                    ps.setQueryTimeout(timeout);
                    ps.setMaxRows(limit+(increment.isBlank()?0:1));
                    ps.setFetchSize(com.tapdata.engine.Connectors.get(c.kind()).fetchSize());
                    try (var rs=ps.executeQuery()) {
                        var md=rs.getMetaData();
                        List<Map<String,Object>> chunk=new ArrayList<>();
                        while (running && rs.next()) {
                            Map<String,Object> row = new LinkedHashMap<>();
                            for (int i=1;i<=md.getColumnCount();i++) row.put(md.getColumnLabel(i),rs.getObject(i));
                            if (!increment.isBlank()) {
                                Object next = row.get(increment);
                                if (!(next instanceof Integer || next instanceof Long)
                                        || cursor!=null && ((Number)next).longValue()<=((Number)cursor).longValue())
                                    throw new IllegalArgumentException("增量字段需为唯一递增整数");
                                if (count==limit) break;
                                cursor=next;
                            }
                            if (chunk.size()==128) {
                                ctx.collect(chunk);
                                chunk=new ArrayList<>();
                            }
                            chunk.add(row);
                            count++;
                        }
                        if (!running) return;
                        ctx.collect(chunk);
                    } finally { active=null; }
                }
            }
            repo.record(node.id(),Map.of("role",node.category(),"label",label,"inputs",0,"outputs",count,
                    "ms",(System.nanoTime()-start)/1000000,"retries",0),cursor);
        } catch (Exception e) {
            repo.recordFailure(node.id(),e);
            throw e;
        }
    }
}
