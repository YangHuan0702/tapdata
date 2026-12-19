CREATE TABLE flow (
    id              VARCHAR(64) PRIMARY KEY,
    name            VARCHAR(120) NOT NULL,
    description     VARCHAR(500),
    status          VARCHAR(24) NOT NULL DEFAULT 'DRAFT',
    graph_definition JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_flow_updated_at ON flow (updated_at DESC);

CREATE TABLE flow_version (
    id               VARCHAR(64) PRIMARY KEY,
    flow_id          VARCHAR(64) NOT NULL REFERENCES flow(id) ON DELETE CASCADE,
    revision         INTEGER NOT NULL,
    name             VARCHAR(120) NOT NULL,
    graph_definition JSONB NOT NULL,
    spec_hash        CHAR(64) NOT NULL,
    created_by       VARCHAR(120),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_flow_version_revision UNIQUE (flow_id, revision)
);

CREATE INDEX idx_flow_version_flow_created ON flow_version (flow_id, created_at DESC);
