CREATE TABLE execution_event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    execution_id varchar(64) NOT NULL REFERENCES execution(id) ON DELETE CASCADE,
    logged_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    message text NOT NULL
);
CREATE INDEX execution_event_latest ON execution_event(execution_id, id DESC);

-- Also capture metrics from runner images that predate stage logging.
CREATE FUNCTION log_execution_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    item record;
    previous_metrics jsonb := '{}'::jsonb;
BEGIN
    IF TG_OP = 'INSERT' OR NEW.state IS DISTINCT FROM OLD.state THEN
        INSERT INTO execution_event(execution_id, message) VALUES (NEW.id,
            CASE NEW.state
                WHEN 'QUEUED' THEN '已入队，等待调度'
                WHEN 'RUNNING' THEN '正在向 Kubernetes 提交 ' || coalesce(NEW.operator_name, 'FlinkDeployment')
                WHEN 'STOPPING' THEN '已请求停止，等待远端资源释放'
                WHEN 'STOPPED' THEN '已停止'
                WHEN 'FAILED' THEN '执行失败，请查看异常详情'
                WHEN 'SUCCESS' THEN '执行成功'
                ELSE NEW.state END);
    END IF;
    IF TG_OP = 'UPDATE' THEN
        previous_metrics := coalesce(OLD.detail->'metrics', '{}'::jsonb);
    END IF;
    IF jsonb_typeof(NEW.detail->'metrics') = 'object' THEN
        FOR item IN SELECT key, value FROM jsonb_each(NEW.detail->'metrics') LOOP
            IF item.value IS DISTINCT FROM (previous_metrics->item.key) THEN
                INSERT INTO execution_event(execution_id, message) VALUES (NEW.id,
                    format('%s · %s 完成，输入 %s 行，输出 %s 行，耗时 %s ms',
                        item.value->>'role', left(coalesce(item.value->>'label',item.key),120),
                        item.value->>'inputs', item.value->>'outputs', item.value->>'ms'));
            END IF;
        END LOOP;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER execution_event_change AFTER INSERT OR UPDATE OF state, detail ON execution
    FOR EACH ROW EXECUTE FUNCTION log_execution_change();
