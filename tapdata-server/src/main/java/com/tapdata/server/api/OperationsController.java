package com.tapdata.server.api;

import java.util.*;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.concurrent.Semaphore;
import com.tapdata.server.service.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@RestController
@RequestMapping("/api/v1")
public class OperationsController {
    private static final Logger log = LoggerFactory.getLogger(OperationsController.class);
    private final JdbcClient db;
    private final Worker worker;
    private final FlowService flows;
    private final ConnectionController connections;
    private final JobService jobs;
    private final ObjectMapper mapper;
    private final Semaphore slots = new Semaphore(2);

    public OperationsController(JdbcClient db, Worker worker, FlowService flows, ConnectionController connections, JobService jobs, ObjectMapper mapper) {
        this.db = db;
        this.worker = worker;
        this.flows = flows;
        this.connections = connections;
        this.jobs = jobs;
        this.mapper = mapper;
    }

    @PostMapping("/inspect/{action:preview|validate|format}")
    JsonNode inspect(@PathVariable String action, @RequestBody JsonNode graph,
                     @RequestParam(defaultValue="") String focus) {
        return worker.call(UUID.randomUUID().toString(),Map.of("graph",graph,"connections",connections.configs(),
                "action",action,"focus",action.equals("preview") ? focus : ""));
    }

    @PostMapping("/flows/{id}/publish")
    @Transactional
    JsonNode publish(@PathVariable String id, @RequestParam String version, @RequestParam int minutes,
                     @RequestParam(defaultValue="false") boolean start) {
        if (minutes < 0 || minutes > 525600) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        var check = inspect("validate", flows.getVersion(id,version).graphDefinition(),"");
        if (!check.has("error")) {
            if (db.sql("SELECT archived FROM flow WHERE id=? FOR UPDATE").param(id)
                    .query(Boolean.class).optional().orElse(true)) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "流程已归档或删除");
            }
            db.sql("""
                INSERT INTO deployment(flow_id,version_id,interval_minutes,next_run)
                VALUES (?,?,?,now()+make_interval(mins=>?))
                ON CONFLICT(flow_id) DO UPDATE SET version_id=excluded.version_id,
                  interval_minutes=excluded.interval_minutes,next_run=excluded.next_run,paused=false
                """).params(id,version,minutes,minutes).update();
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

    @PostMapping("/flows/{id}/submit")
    Map<String, String> submit(@PathVariable String id) {
        flows.getFlow(id);
        return Map.of("flowId", id, "jobName", jobs.submit(id));
    }

    @PostMapping("/flows/{id}/run")
    @Transactional
    void run(@PathVariable String id, @RequestParam(defaultValue="") String retry) {
        db.sql("SELECT id FROM flow WHERE id=? FOR UPDATE").param(id).query(String.class).optional();
        int count = db.sql("""
            INSERT INTO execution(id,flow_id,version_id,state)
            SELECT ?,d.flow_id,CASE WHEN ?='' THEN d.version_id ELSE e.version_id END,'QUEUED'
            FROM deployment d JOIN flow f ON f.id=d.flow_id
            LEFT JOIN execution e ON e.id=? AND e.flow_id=d.flow_id AND e.state IN ('FAILED','STOPPED')
            WHERE d.flow_id=? AND NOT f.archived AND NOT d.paused AND (?='' OR e.id IS NOT NULL)
            ON CONFLICT DO NOTHING
            """).params(UUID.randomUUID().toString(),retry,retry,id,retry).update();
        if (count == 0) throw new ResponseStatusException(HttpStatus.CONFLICT,"请检查发布、暂停状态或等待当前任务结束");
    }

    @GetMapping("/runs")
    List<Map<String,Object>> runs(@RequestParam(defaultValue="") String flow,
                                  @RequestParam(defaultValue="false") boolean alerts) {
        return db.sql("""
            SELECT e.id, e.flow_id AS "flowId", e.version_id AS "versionId", v.revision, f.name,
                e.state, e.started_at AS "startedAt", e.finished_at AS "finishedAt", e.detail::text AS detail, e.acknowledged
            FROM execution e JOIN flow f ON f.id=e.flow_id JOIN flow_version v ON v.id=e.version_id
            WHERE (?='' OR e.flow_id=?) AND (NOT ? OR (e.state='FAILED' AND NOT e.acknowledged))
            ORDER BY e.started_at DESC LIMIT CASE WHEN ? THEN NULL ELSE 250 END
            """).params(flow,flow,alerts,alerts).query().listOfRows();
    }

    @PutMapping("/runs/{id}/ack")
    void acknowledge(@PathVariable String id) {
        db.sql("UPDATE execution SET acknowledged=true WHERE id=?").param(id).update();
    }

    @PutMapping("/runs/{id}/stop")
    void stop(@PathVariable String id) {
        db.sql("""
            UPDATE execution SET state=CASE WHEN state='QUEUED' THEN 'STOPPED' ELSE 'STOPPING' END,
              finished_at=CASE WHEN state='QUEUED' THEN now() END WHERE id=? AND state IN ('QUEUED','RUNNING')
            """).param(id).update();
        worker.stop(id);
    }

    @Scheduled(fixedDelay=2000)
    public void dispatch() {
        db.sql("""
            UPDATE execution SET state='FAILED',finished_at=now(),detail='{"error":"执行进程中断，请核对目标数据"}'
            WHERE state IN ('RUNNING','STOPPING') AND started_at < now()-interval '11 minutes'
            """).update();
        db.sql("""
            WITH due AS (
              UPDATE deployment SET next_run=now()+make_interval(mins=>interval_minutes)
              WHERE NOT paused AND interval_minutes>0 AND next_run<=now()
                AND EXISTS (SELECT 1 FROM flow WHERE id=flow_id AND NOT archived)
              RETURNING flow_id,version_id)
            INSERT INTO execution(id,flow_id,version_id,state)
            SELECT gen_random_uuid()::text,flow_id,version_id,'QUEUED' FROM due ON CONFLICT DO NOTHING
            """).update();
        db.sql("SELECT id FROM execution WHERE state='STOPPING'").query(String.class).list().forEach(worker::stop);
        if (!slots.tryAcquire()) return;
        Thread.startVirtualThread(() -> {
            try {
                db.sql("""
                    UPDATE execution SET state='RUNNING', started_at=now() WHERE id=(
                      SELECT id FROM execution WHERE state='QUEUED' ORDER BY started_at LIMIT 1 FOR UPDATE SKIP LOCKED)
                    RETURNING id,flow_id,version_id
                    """).query(Job.class).optional().ifPresent(this::execute);
            } finally {
                slots.release();
            }
        });
    }

    record Job(String id, String flowId, String versionId) {}

    private void execute(Job job) {
        String state = "FAILED";
        String detail = "{\"error\":\"加载执行配置失败\"}";
        try {
            var graph = flows.getVersion(job.flowId(),job.versionId()).graphDefinition();
            String previous = db.sql("""
                SELECT (detail->'cursors')::text FROM execution WHERE version_id=? AND state='SUCCESS'
                AND detail->'cursors' IS NOT NULL ORDER BY finished_at DESC LIMIT 1
                """).param(job.versionId()).query(String.class).optional().orElse("{}");
            if (db.sql("SELECT state FROM execution WHERE id=?").param(job.id()).query(String.class)
                    .optional().filter("RUNNING"::equals).isEmpty()) return;
            var result = worker.call(job.id(),Map.of("graph",graph,"connections",connections.configs(),
                    "action","run","cursors",worker.cursors(previous)));
            if (!result.has("error")) state = "SUCCESS";
            detail = result.toString();
        } catch (RuntimeException exception) {
            log.error("Flow execution setup failed, flowId={}, executionId={}", job.flowId(), job.id(), exception);
            ObjectNode failure = mapper.createObjectNode();
            failure.put("error", "任务配置读取失败，请检查版本和连接");
            failure.put("trace", stackTrace(exception));
            detail = failure.toString();
        } finally {
            db.sql("""
                UPDATE execution SET state=CASE WHEN state='STOPPING' THEN 'STOPPED' ELSE ? END,
                  detail=?::jsonb, finished_at=now() WHERE id=?
                """).params(state,detail,job.id()).update();
        }
    }

    private static String stackTrace(Throwable error) {
        StringWriter output = new StringWriter();
        error.printStackTrace(new PrintWriter(output));
        String trace = output.toString();
        return trace.length() <= 20000 ? trace : trace.substring(0, 20000) + "\n... 堆栈已截断";
    }
}
