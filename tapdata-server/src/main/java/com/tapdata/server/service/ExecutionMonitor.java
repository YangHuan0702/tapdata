package com.tapdata.server.service;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class ExecutionMonitor {
    private final JdbcClient db;

    @Scheduled(fixedDelay=15000)
    @Transactional
    public void sample() {
        db.sql("""
            INSERT INTO execution_sample(execution_id,inputs,outputs,retries)
            SELECT id,inputs,outputs,retries FROM execution_counters c WHERE NOT EXISTS
                (SELECT 1 FROM execution_sample WHERE execution_id=c.id AND sampled_at>now()-interval '14 seconds')
            ON CONFLICT DO NOTHING
            """).update();
        db.sql("DELETE FROM execution_sample WHERE sampled_at<now()-interval '24 hours'").update();
        db.sql("""
            WITH active AS MATERIALIZED (
                SELECT id FROM execution WHERE state IN ('QUEUED','RUNNING','STOPPING') FOR UPDATE
            )
            INSERT INTO execution_alert(execution_id,code,severity,message)
            SELECT a.id,w.code,w.severity,w.message FROM active a JOIN execution_warnings w USING(id)
            ON CONFLICT DO NOTHING
            """).update();
        db.sql("""
            UPDATE execution_alert a SET resolved_at=now(),next_attempt=NULL
            WHERE a.resolved_at IS NULL AND a.code<>'FAILED'
              AND NOT EXISTS(SELECT FROM execution_warnings w WHERE w.id=a.execution_id AND w.code=a.code)
            """).update();
    }
}
