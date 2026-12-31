package com.tapdata.server.api;

import java.util.*;
import com.tapdata.server.service.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/api/v1")
public class OperationsController {
    private final JdbcClient db;
    private final Worker worker;
    private final FlowService flows;
    private final ConnectionController connections;
    private final JobService jobs;

    public OperationsController(JdbcClient db, Worker worker, FlowService flows, ConnectionController connections, JobService jobs) {
        this.db = db;
        this.worker = worker;
        this.flows = flows;
        this.connections = connections;
        this.jobs = jobs;
    }

    @PostMapping("/inspect/{action:preview|validate|format}")
    JsonNode inspect(@PathVariable String action, @RequestBody JsonNode graph,
                     @RequestParam(defaultValue="") String focus) {
        return worker.call(UUID.randomUUID().toString(),Map.of("graph",graph,"connections",connections.configs(),
                "action",action,"focus",action.equals("preview") ? focus : ""));
    }

    @GetMapping("/resource-defaults")
    Map<String,Object> resourceDefaults() {
        return Map.of("resources",jobs.profile(null),"taskMemory",jobs.defaultTaskMemory());
    }

    @PostMapping("/flows/{id}/publish")
    @Transactional
    JsonNode publish(@PathVariable String id, @RequestParam String version, @RequestParam int minutes,
                     @RequestParam(defaultValue="false") boolean start,
                     @RequestParam(defaultValue="false") boolean streaming,
                     @RequestParam(required=false) Integer taskMemory,
                     @RequestParam(defaultValue="{}") String resources) {
        JobResources profile;
        try {
            profile = jobs.profile(resources);
            if (taskMemory==null) taskMemory=jobs.defaultTaskMemory();
            if (profile.parallelism()>1) {
                var graph = flows.getVersion(id,version).graphDefinition();
                if (!streaming) throw new IllegalArgumentException("批处理并行度必须为 1");
                for (var n : graph.path("nodes")) {
                    var data = n.path("data");
                    if (data.path("enabled").asBoolean(true) && "数据源".equals(data.path("category").asText())
                            && !com.tapdata.engine.Connectors.get(data.path("kind").asText()).info().parallelSource())
                        throw new IllegalArgumentException("并行读取需要支持并行读取的实时源");
                }
            }
        } catch (RuntimeException ex) {
            return new tools.jackson.databind.ObjectMapper().createObjectNode().put("error","请检查资源配置，并行度大于 1 需要支持并行读取的实时源");
        }
        if (taskMemory<256 || taskMemory>1024 || taskMemory%32!=0 || streaming && minutes != 0)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "资源配置或定时间隔无效");
        if (streaming) {
            try {
                com.tapdata.engine.StreamPolicy.validate(flows.getVersion(id,version).graphDefinition());
            } catch (IllegalArgumentException e) {
                return new tools.jackson.databind.ObjectMapper().createObjectNode().put("error", e.getMessage());
            }
        }
        if (minutes < 0 || minutes > 525600) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (start || minutes > 0) requireCluster();
        var check = worker.call(UUID.randomUUID().toString(), Map.of("action", "plan",
                "graph", flows.getVersion(id,version).graphDefinition(), "connections", connections.configs()));
        if (!check.has("error")) {
            if (db.sql("SELECT archived FROM flow WHERE id=? FOR UPDATE").param(id)
                    .query(Boolean.class).optional().orElse(true)) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "流程已归档或删除");
            }
            db.sql("""
                INSERT INTO deployment(flow_id,version_id,interval_minutes,next_run,streaming,task_memory,resources)
                VALUES (?,?,?,now()+make_interval(mins=>?),?,?,?::jsonb)
                ON CONFLICT(flow_id) DO UPDATE SET version_id=excluded.version_id,
                  interval_minutes=excluded.interval_minutes,next_run=excluded.next_run,paused=false, streaming=excluded.streaming, task_memory=excluded.task_memory,resources=excluded.resources
                """).params(id,version,minutes,minutes,streaming,taskMemory,profile.json()).update();
            if (start) run(id, "");
        }
        return check;
    }

    @PutMapping("/flows/{id}/pause")
    void pause(@PathVariable String id, @RequestParam boolean value) {
        int updated = db.sql("UPDATE deployment SET paused=?, next_run=now()+make_interval(mins=>interval_minutes) WHERE flow_id=?")
                .params(value,id).update();
        if (updated == 0) throw new ResponseStatusException(HttpStatus.CONFLICT,"请先发布版本");
    }

    private void requireCluster() {
        try {
            jobs.checkTarget();
        } catch (IllegalStateException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(), e);
        }
    }

    @PostMapping({"/flows/{id}/submit", "/flows/{id}/run"})
    @Transactional
    Map<String, String> run(@PathVariable String id, @RequestParam(defaultValue="") String retry) {
        requireCluster();
        String execution = UUID.randomUUID().toString();
        db.sql("SELECT id FROM flow WHERE id=? FOR UPDATE").param(id).query(String.class).optional();
        int count = db.sql("""
            INSERT INTO execution(id,flow_id,version_id,state,streaming,task_memory,resources)
            SELECT ?,d.flow_id,CASE WHEN ?='' THEN d.version_id ELSE e.version_id END,'QUEUED',
              CASE WHEN e.id IS NULL THEN d.streaming ELSE e.streaming END,
              CASE WHEN e.id IS NULL THEN d.task_memory ELSE e.task_memory END, CASE WHEN e.id IS NULL THEN d.resources ELSE e.resources END
            FROM deployment d JOIN flow f ON f.id=d.flow_id
            LEFT JOIN execution e ON e.id=? AND e.flow_id=d.flow_id AND e.state IN ('FAILED','STOPPED')
            WHERE d.flow_id=? AND NOT f.archived AND NOT d.paused AND (?='' OR e.id IS NOT NULL)
            ON CONFLICT DO NOTHING
            """).params(execution,retry,retry,id,retry).update();
        if (count == 0) throw new ResponseStatusException(HttpStatus.CONFLICT,"请检查发布、暂停状态或等待当前任务结束");
        return Map.of("flowId", id, "executionId", execution, "jobName", "tapdata-" + execution);
    }

    @GetMapping("/runs")
    List<Map<String,Object>> runs(@RequestParam(defaultValue="") String flow,
                                  @RequestParam(defaultValue="") String executionId,
                                  @RequestParam(defaultValue="false") boolean alerts) {
        return db.sql("""
            SELECT e.id, e.flow_id AS "flowId", e.version_id AS "versionId", v.revision, f.name,
                e.resources::text AS resources, e.queued_at AS "queuedAt", e.checkpoint_at AS "checkpointAt",
                e.observed_at AS "observedAt", e.input_at AS "inputAt", e.checkpoint_id AS "checkpointId",
                e.state, e.streaming, e.phase, e.task_memory AS "taskMemory", e.started_at AS "startedAt", e.finished_at AS "finishedAt", e.detail::text AS detail, e.acknowledged,
                CASE WHEN e.web_ui_until > now() THEN e.web_ui_until END AS "webUiUntil",
                (SELECT message FROM execution_event WHERE execution_id=e.id ORDER BY id DESC LIMIT 1) AS progress
            FROM execution e JOIN flow f ON f.id=e.flow_id JOIN flow_version v ON v.id=e.version_id
            WHERE (?='' OR e.id=?) AND (?='' OR e.flow_id=?) AND (NOT ? OR (e.state='FAILED' AND NOT e.acknowledged))
            ORDER BY e.started_at DESC LIMIT CASE WHEN ? THEN NULL ELSE 250 END
            """).params(executionId,executionId,flow,flow,alerts,alerts).query().listOfRows();
    }

    @GetMapping("/runs/{id}/events")
    List<Map<String, Object>> events(@PathVariable String id) {
        return db.sql("""
                SELECT id, logged_at AS "loggedAt", message FROM execution_event
                WHERE execution_id=? ORDER BY id DESC LIMIT 200
                """).param(id).query().listOfRows();
    }

    @GetMapping("/runs/{id}/pod-logs")
    List<Map<String, Object>> podLogs(@PathVariable String id) {
        return db.sql("""
                SELECT pod_name AS "pod", component, restart, content, updated_at AS "updatedAt"
                FROM execution_pod_log WHERE execution_id=? ORDER BY updated_at DESC LIMIT 8
                """).param(id).query().listOfRows();
    }

    @PutMapping("/runs/{id}/release-ui")
    void releaseUi(@PathVariable String id) {
        db.sql("UPDATE execution SET web_ui_until=NULL WHERE id=? AND state='SUCCESS' AND web_ui_until IS NOT NULL")
                .param(id).update();
    }

    @PutMapping("/runs/{id}/ack")
    @Transactional
    void acknowledge(@PathVariable String id) {
        db.sql("UPDATE execution_alert SET acknowledged_at=now(),next_attempt=NULL WHERE execution_id=? AND code='FAILED' AND acknowledged_at IS NULL").param(id).update();
        db.sql("UPDATE execution SET acknowledged=true WHERE id=?").param(id).update();
    }

    @PutMapping("/runs/{id}/stop")
    void stop(@PathVariable String id) {
        db.sql("""
            UPDATE execution SET phase_since=now(),state=CASE WHEN state='QUEUED' THEN 'STOPPED' ELSE 'STOPPING' END,
              finished_at=CASE WHEN state='QUEUED' THEN now() END WHERE id=? AND state IN ('QUEUED','RUNNING')
            """).param(id).update();
    }
}
