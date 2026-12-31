package com.tapdata.server.api;

import java.time.OffsetDateTime;
import java.util.*;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import com.tapdata.server.service.FlowService;
import com.tapdata.server.api.FlowRequests.SaveFlow;

@RestController
@RequestMapping("/api/v1/flows")
public class WorkspaceController {
    private final JdbcClient db;
    private final FlowService flows;

    public WorkspaceController(JdbcClient db, FlowService flows) {
        this.db = db;
        this.flows = flows;
    }

    @GetMapping("/summary")
    List<Map<String,Object>> summary() {
        return db.sql("""
            SELECT f.id, f.name, f.description, f.archived, f.updated_at AS "updatedAt", f.created_at AS "createdAt",
                coalesce(d.interval_minutes,0) AS minutes, d.streaming, d.resources::text AS resources, d.task_memory AS "taskMemory", v.revision, e.started_at AS "lastRun",
                CASE WHEN d.paused THEN 'PAUSED' WHEN d.flow_id IS NULL THEN 'DRAFT'
                     ELSE coalesce(e.state,'PUBLISHED') END AS status,
                (SELECT jsonb_agg(jsonb_build_object('kind',n->'data'->>'kind','category',n->'data'->>'category',
                      'connectionId', n->'data'->>'connectionId','increment',n->'data'->>'increment','label',n->'data'->>'label'))::text
                 FROM jsonb_array_elements(graph_definition->'nodes') n) AS components
            FROM flow f LEFT JOIN deployment d ON f.id=d.flow_id
            LEFT JOIN (SELECT id,revision FROM flow_version) v ON v.id=d.version_id
            LEFT JOIN LATERAL (SELECT state,started_at FROM execution WHERE flow_id=f.id AND version_id=d.version_id
                               ORDER BY started_at DESC LIMIT 1) e ON true
            ORDER BY f.updated_at DESC
            """).query().listOfRows();
    }

    @GetMapping("/{id}/history")
    List<Map<String,Object>> history(@PathVariable String id) {
        return db.sql("""
            SELECT id, name, revision, note, created_by AS "createdBy", created_at AS "createdAt",
                jsonb_array_length(graph_definition->'nodes') AS nodes,
                jsonb_array_length(graph_definition->'edges') AS edges
            FROM flow_version WHERE flow_id=? ORDER BY revision DESC
            """).param(id).query().listOfRows();
    }

    @PostMapping("/{id}/snapshot")
    Map<String,Object> snapshot(@PathVariable String id, @Valid @RequestBody SaveFlow request) {
        return flows.snapshot(id, request);
    }

    @PostMapping("/{id}/restore/{version}")
    FlowResponses.FlowView restore(@PathVariable String id, @PathVariable String version,
                                   @RequestParam OffsetDateTime expected) {
        return flows.restore(id, version, expected);
    }

    @Transactional
    @PutMapping("/{id}/archive")
    void archive(@PathVariable String id, @RequestParam boolean value) {
        db.sql("UPDATE flow SET archived=? WHERE id=?").params(value,id).update();
        if (value) db.sql("UPDATE deployment SET paused=true, next_run=null WHERE flow_id=?").param(id).update();
    }

    @DeleteMapping("/{id}")
    void delete(@PathVariable String id) {
        int count = db.sql("""
            DELETE FROM flow WHERE id=? AND archived AND NOT EXISTS
            (SELECT 1 FROM execution WHERE flow_id=? AND finished_at IS NULL)
            """).params(id,id).update();
        if (count == 0) throw new ResponseStatusException(HttpStatus.CONFLICT,"请先归档并等待任务结束");
    }
}
