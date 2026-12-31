ALTER TABLE deployment ADD COLUMN streaming boolean NOT NULL DEFAULT false,
    ADD COLUMN task_memory integer NOT NULL DEFAULT 256 CHECK (task_memory IN (256,320,384)),
    ADD CONSTRAINT streaming_no_timer CHECK (NOT streaming OR interval_minutes=0);
ALTER TABLE execution ADD COLUMN streaming boolean NOT NULL DEFAULT false,
    ADD COLUMN task_memory integer NOT NULL DEFAULT 256,
    ADD COLUMN phase text,
    ADD COLUMN phase_since timestamptz NOT NULL DEFAULT now();
CREATE INDEX execution_queue ON execution(started_at) WHERE state='QUEUED';

-- Live metrics are cumulative snapshots. Keep the existing completion events for batch jobs.
DROP TRIGGER execution_event_change ON execution;
CREATE TRIGGER execution_event_change AFTER INSERT OR UPDATE OF state ON execution
    FOR EACH ROW EXECUTE FUNCTION log_execution_change();
CREATE TRIGGER execution_batch_metrics AFTER UPDATE OF detail ON execution
    FOR EACH ROW WHEN (NOT NEW.streaming AND OLD.state = NEW.state)
    EXECUTE FUNCTION log_execution_change();
