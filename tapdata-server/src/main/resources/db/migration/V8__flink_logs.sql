CREATE TABLE execution_pod_log (
    execution_id varchar(64) NOT NULL REFERENCES execution(id) ON DELETE CASCADE,
    pod_name text NOT NULL,
    restart integer NOT NULL,
    component text NOT NULL,
    content text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (execution_id, pod_name, restart)
);
