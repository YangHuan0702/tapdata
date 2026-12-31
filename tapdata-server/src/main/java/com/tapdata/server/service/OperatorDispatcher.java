package com.tapdata.server.service;

import com.tapdata.engine.LogSanitizer;
import io.fabric8.kubernetes.client.KubernetesClientException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.beans.factory.annotation.Value;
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
    private final FlinkLogCollector logs;
    private final ObjectMapper mapper;
    @Value("${kubernetes.max-concurrent-jobs:1}") private int maxConcurrentJobs = 1;
    @Value("${kubernetes.max-streams:1}") private int maxStreams = 1;
    private boolean offline;
    private final Map<String, String> lastStatus = new java.util.HashMap<>();

    private void progress(Job job, String message) {
        if (message.equals(lastStatus.get(job.id()))) return;
        log.info("executionId={} {}", job.id(), message);
        try {
            db.sql("""
                    INSERT INTO execution_event(execution_id,message)
                    SELECT id,? FROM execution WHERE id=? AND state IN ('RUNNING','STOPPING')
                    """).params(message, job.id()).update();
            lastStatus.put(job.id(), message);
        } catch (RuntimeException failure) {
            log.warn("进度记录失败 executionId={}", job.id(), failure);
        }
    }

    static String phase(JsonNode status) {
        String state = status.path("jobStatus").path("state").asText("");
        if (!state.isBlank()) return state;
        return switch (status.path("jobManagerDeploymentStatus").asText("")) {
            case "READY","DEPLOYED_NOT_READY" -> "INITIALIZING";
            case "DEPLOYING" -> "SCHEDULING";
            default -> "DEPLOYING";
        };
    }

    static String describe(JsonNode status) {
        String lifecycle = status.path("lifecycleState").asText("");
        String manager = status.path("jobManagerDeploymentStatus").asText("");
        String state = status.path("jobStatus").path("state").asText("");
        var stages = new java.util.ArrayList<String>();
        if (!lifecycle.isBlank()) stages.add("Operator " + lifecycle);
        if (!manager.isBlank()) stages.add("JobManager " + manager);
        if (!state.isBlank()) stages.add("Flink 作业 " + state);
        if (!status.path("error").asText("").isBlank()) stages.add("Operator 已报告异常");
        return stages.isEmpty() ? "已创建 FlinkDeployment，等待 Operator 回报状态" : String.join(" · ", stages);
    }

    static String reason(Throwable failure) {
        Throwable cause = failure;
        while (cause.getCause() != null && cause != cause.getCause()) cause = cause.getCause();
        if (cause instanceof java.security.cert.CertificateException cert) {
            String message = String.valueOf(cert.getMessage());
            if (message.contains("No subject alternative names matching IP address"))
                return "Kubernetes API 证书未包含当前访问的 IP 地址，请检查证书 SAN";
            return "Kubernetes API 证书校验失败 · " + cert.getClass().getSimpleName();
        }
        if (cause instanceof java.net.SocketTimeoutException) return "Kubernetes API 请求超时";
        if (cause instanceof java.net.ConnectException) return "无法连接 Kubernetes API";
        if (cause instanceof java.net.UnknownHostException) return "无法解析 Kubernetes API 主机名";
        return failure instanceof KubernetesClientException api && api.getCode() > 0
                ? "HTTP " + api.getCode() : cause.getClass().getSimpleName();
    }

    record Job(String id, String flowId, String versionId, String state, String operatorName, boolean streaming, int taskMemory, String resources) {}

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
              RETURNING flow_id,version_id,task_memory,resources)
            INSERT INTO execution(id,flow_id,version_id,state,task_memory,resources)
            SELECT gen_random_uuid()::text,flow_id,version_id,'QUEUED',task_memory,resources FROM due ON CONFLICT DO NOTHING
            """).update();
        var running = db.sql("""
                SELECT id,flow_id,version_id,state,operator_name,streaming,task_memory,resources::text AS resources FROM execution
                WHERE operator_name IS NOT NULL
                  AND (state <> 'SUCCESS' OR web_ui_until IS NULL OR web_ui_until <= now())
                ORDER BY started_at
                """).query(Job.class).list();
        lastStatus.keySet().removeIf(id -> running.stream().noneMatch(job -> job.id().equals(id)));
        for (Job job : running) {
            try {
                reconcile(job);
            } catch (RuntimeException e) {
                progress(job, "无法获取远端状态，将重试 · " + reason(e));
                log.error("无法同步远端任务，将重试 executionId={}", job.id(), e);
            }
        }
        long activeJobs = db.sql("SELECT count(*) FROM execution WHERE state IN ('RUNNING','STOPPING')")
                .query(Long.class).single();
        if (activeJobs >= Math.max(1, maxConcurrentJobs)) return;
        db.sql("""
                UPDATE execution SET state='RUNNING', phase='SUBMITTING',phase_since=now(), started_at=now(), operator_name='tapdata-'||id
                WHERE id=(SELECT id FROM execution WHERE state='QUEUED'
                          AND (NOT streaming OR (SELECT count(*) FROM execution
                              WHERE streaming AND state IN ('RUNNING','STOPPING')) < ?)
                          ORDER BY started_at LIMIT 1 FOR UPDATE SKIP LOCKED)
                RETURNING id,flow_id,version_id,state,operator_name,streaming,task_memory,resources::text AS resources
                """).param(maxStreams).query(Job.class).optional().ifPresent(this::submit);
    }

    private void submit(Job job) {
        log.info("提交 FlinkDeployment executionId={} flowId={} deployment={}", job.id(), job.flowId(), job.operatorName());
        try {
            jobs.submit(job.operatorName(), job.flowId(), job.versionId(), job.id(), job.streaming(), job.taskMemory(), jobs.profile(job.resources()));
            progress(job, "已创建 FlinkDeployment，等待 Operator 回报状态");
        } catch (KubernetesClientException e) {
            // A timeout or conflict may mean the API already created this execution.
            if (e.getCode() <= 0 || e.getCode() == 409 || e.getCode() >= 500) {
                progress(job, "Kubernetes 提交结果待确认 · " + reason(e));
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
        finish(job, "FAILED", Map.of("error", LogSanitizer.clean(String.valueOf(e.getMessage())), "trace", LogSanitizer.clean(trace.toString())));
    }

    static boolean invalidStartupConfig(JsonNode status) {
        if (!"MISSING".equals(status.path("jobManagerDeploymentStatus").asText(""))
                || !status.path("jobStatus").path("state").asText("").isBlank()) return false;
        var error = status.path("error");
        String cause = error.isObject() ? error.toString() : error.asText("");
        return cause.contains("org.apache.flink.configuration.IllegalConfigurationException")
                || cause.contains("TaskManager memory configuration failed")
                || cause.contains("JobManager memory configuration failed");
    }

    private void reconcile(Job job) {
        var resource = jobs.find(job.operatorName(), job.id());
        if (resource == null) {
            if (job.state().equals("RUNNING")) progress(job, "未查到 FlinkDeployment，等待再次确认");
            db.sql("""
                    UPDATE execution SET operator_name=NULL, phase=NULL, web_ui_until=NULL,
                    state=CASE state WHEN 'STOPPING' THEN 'STOPPED' WHEN 'RUNNING' THEN 'FAILED' ELSE state END,
                    finished_at=coalesce(finished_at,now()),
                    detail=CASE WHEN state='RUNNING' THEN coalesce(detail,'{}') ||
                      '{"error":"远端 FlinkDeployment 不存在，请检查提交日志和目标数据"}'::jsonb ELSE detail END
                    WHERE id=? AND (state!='RUNNING' OR started_at < now()-interval '30 seconds')
                    """).param(job.id()).update();
            return;
        }
        if (!job.state().equals("RUNNING")) {
            if ("STOPPING".equals(job.state()))
                db.sql("UPDATE execution SET observed_at=now() WHERE id=? AND (observed_at IS NULL OR observed_at<now()-interval '10 seconds')")
                    .param(job.id()).update();
            if (resource.getMetadata().getDeletionTimestamp() == null) {
                if (job.state().equals("STOPPING")) logs.capture(job, true);
                jobs.delete(resource);
            }
            return;
        }
        JsonNode status = mapper.valueToTree(resource.getStatus());
        progress(job, describe(status));
        String state = status.path("jobStatus").path("state").asText("");
        String phase = phase(status);
        db.sql("""
            UPDATE execution SET observed_at=now(),
                running_since=CASE WHEN ?='RUNNING' THEN coalesce(running_since,now()) END
            WHERE id=? AND (observed_at IS NULL OR observed_at < now()-interval '10 seconds' OR phase IS DISTINCT FROM ?)
            """).params(phase,job.id(),phase).update();
        if (!phase.equals("RUNNING") && !java.util.Set.of("FINISHED","FAILED","CANCELED").contains(state)
                && db.sql("SELECT (phase IS DISTINCT FROM 'RUNNING' AND phase_since < now()-make_interval(secs=>?)) FROM execution WHERE id=?")
                    .params(Math.max(30,jobs.profile(job.resources()).startupSeconds()),job.id()).query(Boolean.class).single()) {
            logs.capture(job,true);
            finish(job, "FAILED", Map.of("error","启动或恢复超时 · " + describe(status)));
            return;
        }
        db.sql("""
            UPDATE execution SET phase=?,phase_since=CASE WHEN phase='RUNNING' THEN now() ELSE phase_since END
            WHERE id=? AND phase IS DISTINCT FROM ?
            """).params(phase,job.id(),phase).update();
        var reported = status.path("error");
        String error = reported.isObject() ? reported.toString() : reported.asText("");
        if ("FINISHED".equals(state)) {
            logs.capture(job, true);
            finish(job, "SUCCESS", Map.of("jobName", job.operatorName()));
        } else if (invalidStartupConfig(status)) {
            progress(job, "Flink 启动配置无效，未创建 JobManager，请查看异常详情");
            finish(job, "FAILED", Map.of("error", "Flink 启动配置无效，未创建 JobManager",
                    "trace", LogSanitizer.clean(error), "jobName", job.operatorName()));
        } else if ("FAILED".equals(state) || "CANCELED".equals(state)
                || "ERROR".equals(status.path("jobManagerDeploymentStatus").asText(""))
                || "FAILED".equals(status.path("lifecycleState").asText(""))) {
            logs.capture(job, true);
            finish(job, "FAILED", Map.of("error", error.isBlank() ? "Flink 任务异常 " + state : LogSanitizer.clean(error),
                    "jobName", job.operatorName()));
        } else {
            logs.capture(job, false);
        }
    }

    private void finish(Job job, String state, Map<String, String> report) {
        log.info("执行结束 executionId={} state={}", job.id(), state);
        int minutes = "SUCCESS".equals(state) ? jobs.retentionMinutes() : 0;
        // Retain only the latest successful deployment on this small cluster.
        db.sql("""
                WITH completed AS (
                    UPDATE execution SET phase=NULL, state=?, finished_at=now(), detail=?::jsonb || coalesce(detail,'{}'),
                        web_ui_until=CASE WHEN ? > 0 THEN now()+make_interval(mins => ?) END
                    WHERE id=? AND state='RUNNING' RETURNING id, state
                )
                UPDATE execution SET web_ui_until=NULL
                WHERE web_ui_until IS NOT NULL AND state='SUCCESS'
                  AND EXISTS (SELECT 1 FROM completed c WHERE c.state='SUCCESS' AND c.id<>execution.id)
                """).params(state, mapper.writeValueAsString(report), minutes, minutes, job.id()).update();
    }
}
