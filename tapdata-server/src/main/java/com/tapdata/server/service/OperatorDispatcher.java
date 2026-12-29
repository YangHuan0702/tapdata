package com.tapdata.server.service;

import io.fabric8.kubernetes.client.KubernetesClientException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class OperatorDispatcher {
    private final JdbcClient db;
    private final JobService jobs;
    private final ObjectMapper mapper;
    private boolean offline;

    record Job(String id, String flowId, String versionId, String state, String operatorName) {}

    @Scheduled(fixedDelay = 3000)
    public void dispatch() {
        try {
            jobs.checkTarget();
            offline = false;
        } catch (IllegalStateException e) {
            if (!offline) log.warn("远端任务调度暂停，{}", e.getMessage());
            offline = true;
            return;
        }
        db.sql("""
            WITH due AS (
              UPDATE deployment SET next_run=now()+make_interval(mins=>interval_minutes)
              WHERE NOT paused AND interval_minutes>0 AND next_run<=now()
                AND EXISTS (SELECT 1 FROM flow WHERE id=flow_id AND NOT archived)
              RETURNING flow_id,version_id)
            INSERT INTO execution(id,flow_id,version_id,state)
            SELECT gen_random_uuid()::text,flow_id,version_id,'QUEUED' FROM due ON CONFLICT DO NOTHING
            """).update();
        var running = db.sql("""
                SELECT id,flow_id,version_id,state,operator_name FROM execution
                WHERE operator_name IS NOT NULL ORDER BY started_at
                """).query(Job.class).list();
        for (Job job : running) {
            try {
                reconcile(job);
            } catch (RuntimeException e) {
                log.error("无法同步远端任务，将重试 executionId={}", job.id(), e);
            }
        }
        if (running.size() >= 2) return;
        db.sql("""
                UPDATE execution SET state='RUNNING', started_at=now(), operator_name='tapdata-'||id
                WHERE id=(SELECT id FROM execution WHERE state='QUEUED'
                          ORDER BY started_at LIMIT 1 FOR UPDATE SKIP LOCKED)
                RETURNING id,flow_id,version_id,state,operator_name
                """).query(Job.class).optional().ifPresent(this::submit);
    }

    private void submit(Job job) {
        try {
            jobs.submit(job.operatorName(), job.flowId(), job.versionId(), job.id());
        } catch (KubernetesClientException e) {
            // A timeout or conflict may mean the API already created this execution.
            if (e.getCode() <= 0 || e.getCode() == 409 || e.getCode() >= 500) {
                log.warn("提交结果待确认 executionId={}", job.id(), e);
                return;
            }
            failed(job, e);
        } catch (RuntimeException e) {
            failed(job, e);
        }
    }

    private void failed(Job job, Exception e) {
        log.error("提交 FlinkDeployment 失败 executionId={}", job.id(), e);
        var trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace));
        finish(job, "FAILED", Map.of("error", String.valueOf(e.getMessage()), "trace", trace.toString()));
    }

    private void reconcile(Job job) {
        var resource = jobs.find(job.operatorName(), job.id());
        if (resource == null) {
            db.sql("""
                    UPDATE execution SET operator_name=NULL,
                    state=CASE state WHEN 'STOPPING' THEN 'STOPPED' WHEN 'RUNNING' THEN 'FAILED' ELSE state END,
                    finished_at=coalesce(finished_at,now()),
                    detail=CASE WHEN state='RUNNING' THEN coalesce(detail,'{}') ||
                      '{"error":"远端 FlinkDeployment 不存在，请检查提交日志和目标数据"}'::jsonb ELSE detail END
                    WHERE id=? AND (state!='RUNNING' OR started_at < now()-interval '30 seconds')
                    """).param(job.id()).update();
            return;
        }
        if (!job.state().equals("RUNNING")) {
            if (resource.getMetadata().getDeletionTimestamp() == null) jobs.delete(resource);
            return;
        }
        JsonNode status = mapper.valueToTree(resource.getAdditionalProperties().get("status"));
        String state = status.path("jobStatus").path("state").asText("");
        String error = status.path("error").asText("");
        if ("FINISHED".equals(state)) {
            finish(job, "SUCCESS", Map.of("jobName", job.operatorName()));
        } else if ("FAILED".equals(state) || "CANCELED".equals(state)
                || "ERROR".equals(status.path("jobManagerDeploymentStatus").asText(""))
                || "FAILED".equals(status.path("lifecycleState").asText(""))) {
            finish(job, "FAILED", Map.of("error", error.isBlank() ? "Flink 任务异常 " + state : error,
                    "jobName", job.operatorName()));
        }
    }

    private void finish(Job job, String state, Map<String, String> report) {
        db.sql("""
                UPDATE execution SET state=?, finished_at=now(), detail=?::jsonb || coalesce(detail,'{}')
                WHERE id=? AND state='RUNNING'
                """).params(state, mapper.writeValueAsString(report), job.id()).update();
    }
}
