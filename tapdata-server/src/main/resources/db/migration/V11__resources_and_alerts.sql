ALTER TABLE deployment DROP CONSTRAINT deployment_task_memory_check;
ALTER TABLE deployment ADD CONSTRAINT deployment_task_memory_check
    CHECK (task_memory BETWEEN 256 AND 1024 AND task_memory % 32 = 0);
ALTER TABLE deployment ADD COLUMN resources jsonb NOT NULL DEFAULT '{}';
ALTER TABLE execution ADD COLUMN resources jsonb NOT NULL DEFAULT '{}',
    ADD COLUMN observed_at timestamptz,
    ADD COLUMN checkpoint_at timestamptz,
    ADD COLUMN checkpoint_id bigint,
    ADD COLUMN input_at timestamptz,
    ADD COLUMN running_since timestamptz,
    ADD COLUMN queued_at timestamptz NOT NULL DEFAULT now();
UPDATE execution SET queued_at=started_at;

CREATE TABLE execution_sample (
    execution_id varchar(64) REFERENCES execution ON DELETE CASCADE,
    sampled_at timestamptz NOT NULL DEFAULT now(),
    inputs bigint NOT NULL, outputs bigint NOT NULL, retries int NOT NULL,
    PRIMARY KEY (execution_id,sampled_at)
);
CREATE INDEX sample_expiry ON execution_sample(sampled_at);

CREATE TABLE execution_alert (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    execution_id varchar(64) NOT NULL REFERENCES execution ON DELETE CASCADE,
    code text NOT NULL, severity text NOT NULL, message text NOT NULL,
    opened_at timestamptz NOT NULL DEFAULT now(), acknowledged_at timestamptz,
    resolved_at timestamptz, attempts int NOT NULL DEFAULT 0,
    next_attempt timestamptz DEFAULT now(), delivered_at timestamptz
);
CREATE UNIQUE INDEX alert_active ON execution_alert(execution_id,code) WHERE resolved_at IS NULL;
CREATE INDEX alert_recent ON execution_alert(opened_at DESC);
CREATE INDEX alert_delivery ON execution_alert(next_attempt) WHERE next_attempt IS NOT NULL;
INSERT INTO execution_alert(execution_id,code,severity,message,opened_at,next_attempt)
SELECT id,'FAILED','critical','作业执行失败',coalesce(finished_at,started_at),NULL
FROM execution WHERE state='FAILED' AND NOT acknowledged;

CREATE FUNCTION track_execution_health() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('FAILED','STOPPED','SUCCESS') THEN
        UPDATE execution_alert SET resolved_at=now(),next_attempt=NULL
        WHERE execution_id=NEW.id AND resolved_at IS NULL AND code <> 'FAILED';
        IF NEW.state='FAILED' THEN
            INSERT INTO execution_alert(execution_id,code,severity,message)
            VALUES(NEW.id,'FAILED','critical','作业执行失败，请查看执行日志') ON CONFLICT DO NOTHING;
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER execution_health AFTER UPDATE OF state ON execution
    FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM NEW.state) EXECUTE FUNCTION track_execution_health();

CREATE VIEW execution_counters AS
SELECT e.id,coalesce(sum((m->>'outputs')::bigint) FILTER (WHERE m->>'role'='数据源'),0)::bigint AS inputs,
       coalesce(sum((m->>'outputs')::bigint) FILTER (WHERE m->>'role'='数据目标'),0)::bigint AS outputs,
       coalesce(max((m->>'retries')::int),0) AS retries
FROM execution e LEFT JOIN LATERAL jsonb_each(CASE WHEN jsonb_typeof(e.detail->'metrics')='object' THEN e.detail->'metrics' ELSE '{}'::jsonb END) item(k,m) ON true
WHERE e.state='RUNNING' GROUP BY e.id;

CREATE VIEW execution_warnings AS
SELECT e.id, rule.code, rule.severity, rule.message
FROM execution e
CROSS JOIN LATERAL (VALUES
    ('QUEUE','warning','排队超过阈值，请检查并发和资源',
        state='QUEUED' AND queued_at < now()-make_interval(secs=>coalesce((resources->>'queueSeconds')::int,300))),
    ('START','warning','启动或恢复耗时过长',
        state='RUNNING' AND phase IS DISTINCT FROM 'RUNNING' AND phase_since < now()-interval '60 seconds'),
    ('STOP','warning','停止超过两分钟，检查远端资源清理',
        state='STOPPING' AND phase_since < now()-interval '120 seconds'),
    ('REMOTE','critical','远端状态同步中断超过一分钟',
        state IN ('RUNNING','STOPPING') AND coalesce(observed_at,started_at) < now()-interval '60 seconds'),
    ('CHECKPOINT','critical','超过两分钟未收到成功 Checkpoint',
        streaming AND state='RUNNING' AND phase='RUNNING' AND greatest(running_since,checkpoint_at) < now()-interval '120 seconds'),
    ('IDLE','warning','源端超过设定时间无新增数据',
        streaming AND state='RUNNING' AND phase='RUNNING' AND (resources->>'idleSeconds')::int>0
        AND greatest(running_since,input_at)<now()-make_interval(secs=>(resources->>'idleSeconds')::int)),
    ('RESTART','warning','Flink 正在重启',state='RUNNING' AND phase='RESTARTING')
) rule(code,severity,message,active)
WHERE e.state IN ('QUEUED','RUNNING','STOPPING') AND rule.active;

-- Providers select the location type. Enforce one complete address regardless of provider name.
ALTER TABLE data_connection DROP CONSTRAINT connection_location,
    ADD CONSTRAINT connection_location CHECK (
        (bucket IS NOT NULL AND region IS NOT NULL AND root_directory IS NULL AND host IS NULL AND port IS NULL)
        OR (root_directory IS NOT NULL AND bucket IS NULL AND region IS NULL AND host IS NULL AND port IS NULL)
        OR (host IS NOT NULL AND port IS NOT NULL AND bucket IS NULL AND region IS NULL AND root_directory IS NULL)
    );
