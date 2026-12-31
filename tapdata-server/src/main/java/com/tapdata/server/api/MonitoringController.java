package com.tapdata.server.api;

import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1")
public class MonitoringController {
    private final JdbcClient db;
    private final boolean webhook;

    public MonitoringController(JdbcClient db,@Value("${tapdata.alert-webhook:}") String url) {
        this.db=db;
        webhook=!url.isBlank();
    }

    @GetMapping("/monitor")
    Map<String,Object> overview() {
        var totals=db.sql("""
            SELECT count(*) FILTER (WHERE state='QUEUED') AS queued,
                count(*) FILTER (WHERE state='RUNNING') AS running,
                count(*) FILTER (WHERE state='FAILED' AND finished_at>=now()-interval '24 hours') AS failed,
                count(*) FILTER (WHERE state='SUCCESS' AND finished_at>=now()-interval '24 hours') AS succeeded,
                (SELECT count(*) FROM execution_alert WHERE resolved_at IS NULL AND acknowledged_at IS NULL) AS pending,
                (SELECT count(*) FROM execution_alert WHERE resolved_at IS NULL AND acknowledged_at IS NULL AND severity='critical') AS critical
            FROM execution
            """).query().singleRow();
        return Map.of("totals",totals,"webhook",webhook);
    }

    @GetMapping("/runs/{id}/samples")
    List<Map<String,Object>> history(@PathVariable String id) {
        return db.sql("""
            SELECT sampled_at AS "at",inputs,outputs,retries FROM execution_sample WHERE execution_id=?
            ORDER BY sampled_at DESC LIMIT 120
            """).param(id).query().listOfRows();
    }

    @GetMapping("/alerts")
    List<Map<String,Object>> alerts(@RequestParam(defaultValue="pending") String status) {
        return db.sql("""
            SELECT a.id,a.execution_id AS "executionId",a.code,a.severity,a.message,a.opened_at AS "openedAt",
                a.acknowledged_at AS "acknowledgedAt",a.resolved_at AS "resolvedAt",
                a.delivered_at AS "deliveredAt",a.attempts,a.next_attempt AS "nextAttempt",f.name,e.state
            FROM execution_alert a JOIN execution e ON e.id=a.execution_id JOIN flow f ON f.id=e.flow_id
            WHERE CASE ? WHEN 'resolved' THEN a.resolved_at IS NOT NULL
                WHEN 'ack' THEN a.acknowledged_at IS NOT NULL AND a.resolved_at IS NULL
                ELSE a.acknowledged_at IS NULL AND a.resolved_at IS NULL END
            ORDER BY a.opened_at DESC LIMIT CASE WHEN ?='pending' THEN NULL ELSE 500 END
            """).params(status,status).query().listOfRows();
    }

    @PutMapping("/alerts/{id}/ack")
    @Transactional
    void acknowledge(@PathVariable long id) {
        db.sql("""
            WITH changed AS (
                UPDATE execution_alert SET acknowledged_at=now(), next_attempt=NULL
                WHERE id=? AND resolved_at IS NULL AND acknowledged_at IS NULL RETURNING execution_id,code)
            UPDATE execution SET acknowledged=true WHERE id IN
                (SELECT execution_id FROM changed WHERE code='FAILED')
            """).param(id).update();
    }
}
