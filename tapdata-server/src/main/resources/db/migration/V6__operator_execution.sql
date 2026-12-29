ALTER TABLE execution ADD COLUMN operator_name varchar(63);
CREATE INDEX execution_operator ON execution(operator_name) WHERE operator_name IS NOT NULL;

-- Local threads cannot survive the upgrade to Operator-managed executions.
UPDATE execution SET state='FAILED',finished_at=now(),
    detail='{"error":"旧版执行器已停止，请先核对目标数据再重试"}'::jsonb
WHERE state IN ('RUNNING','STOPPING') AND operator_name IS NULL;
