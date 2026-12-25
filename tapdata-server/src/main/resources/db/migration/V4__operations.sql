ALTER TABLE flow ADD COLUMN archived boolean NOT NULL DEFAULT false;
ALTER TABLE flow_version ADD COLUMN note varchar(500);
ALTER TABLE data_connection ADD COLUMN tested_at timestamptz, ADD COLUMN test_result text;

CREATE TABLE deployment (
    flow_id varchar(64) PRIMARY KEY REFERENCES flow ON DELETE CASCADE,
    version_id varchar(64) NOT NULL REFERENCES flow_version ON DELETE CASCADE,
    interval_minutes integer NOT NULL CHECK (interval_minutes BETWEEN 0 AND 525600),
    next_run timestamptz,
    paused boolean NOT NULL DEFAULT false
);

CREATE TABLE execution (
    id varchar(64) PRIMARY KEY,
    flow_id varchar(64) NOT NULL REFERENCES flow ON DELETE CASCADE,
    version_id varchar(64) NOT NULL REFERENCES flow_version ON DELETE CASCADE,
    state varchar(24) NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    detail jsonb,
    acknowledged boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX one_active_execution ON execution(flow_id) WHERE state IN ('QUEUED','RUNNING','STOPPING');
CREATE INDEX execution_time ON execution(started_at DESC);
