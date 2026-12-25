ALTER TABLE data_connection
    ALTER COLUMN host DROP NOT NULL,
    ALTER COLUMN port DROP NOT NULL,
    ADD COLUMN bucket VARCHAR(63),
    ADD COLUMN region VARCHAR(64),
    ADD COLUMN root_directory VARCHAR(1024),
    ADD CONSTRAINT connection_location CHECK (
        (kind = 's3' AND bucket IS NOT NULL AND region IS NOT NULL AND root_directory IS NULL AND host IS NULL AND port IS NULL)
        OR (kind = 'local' AND root_directory IS NOT NULL AND bucket IS NULL AND region IS NULL AND host IS NULL AND port IS NULL)
        OR (kind NOT IN ('s3', 'local') AND host IS NOT NULL AND port IS NOT NULL AND bucket IS NULL AND region IS NULL AND root_directory IS NULL)
    );
