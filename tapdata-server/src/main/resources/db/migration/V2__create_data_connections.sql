CREATE TABLE data_connection (
    id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    kind VARCHAR(20) NOT NULL,
    host VARCHAR(255) NOT NULL,
    port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
    database_name VARCHAR(128) NOT NULL,
    username VARCHAR(128) NOT NULL,
    credential_ref VARCHAR(128) NOT NULL
);
