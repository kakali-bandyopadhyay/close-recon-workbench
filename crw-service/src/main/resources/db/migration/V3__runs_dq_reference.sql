ALTER TABLE close_version_supersession
    ADD COLUMN reason text NOT NULL,
    ADD COLUMN actor varchar(64) NOT NULL;

ALTER TABLE break
    ADD COLUMN recon_type varchar(8) NOT NULL,
    ADD COLUMN as_of_date date NOT NULL,
    ADD COLUMN secondary_reasons jsonb NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN internal_ids jsonb,
    ADD COLUMN external_ids jsonb,
    ADD COLUMN signed_diff numeric(28,10),
    ADD COLUMN materiality_usd numeric(28,10);
CREATE INDEX ix_break_fund_recon_date ON break(fund_id,recon_type,as_of_date);
COMMENT ON INDEX ix_break_fund_recon_date IS 'Query: list breaks for a fund, reconciliation type and as-of date.';

ALTER TABLE break_episode
    ADD COLUMN fund_id varchar(32) NOT NULL,
    ADD COLUMN recon_type varchar(8) NOT NULL;
CREATE INDEX ix_break_episode_fund_recon ON break_episode(fund_id,recon_type,status,first_seen);
COMMENT ON INDEX ix_break_episode_fund_recon IS 'Query: list break episodes for a fund and reconciliation type by status and age.';

ALTER TABLE recon_run
    ADD COLUMN input_digest char(64) NOT NULL,
    ADD COLUMN trigger_id uuid,
    ADD COLUMN git_commit varchar(48) NOT NULL;
ALTER TABLE recon_run ADD CONSTRAINT chk_recon_run_status
    CHECK (status IN ('COMPLETE','BLOCKED_INCOMPLETE'));

ALTER TABLE dq_result
    ADD COLUMN fund_id varchar(32) NOT NULL,
    ADD COLUMN as_of_date date NOT NULL,
    ADD COLUMN recon_type varchar(8) NOT NULL,
    ADD COLUMN origin varchar(8) NOT NULL CHECK (origin IN ('INGEST','RUN'));
ALTER TABLE dq_result ADD CONSTRAINT chk_dq_result_severity
    CHECK (severity IN ('INFO','WARNING','BLOCKING'));

ALTER TABLE close_version ADD CONSTRAINT chk_close_version_status
    CHECK (status IN ('OPEN','PREPARED','REVIEWED','APPROVED','LOCKED','STALE','ABANDONED'));
ALTER TABLE post_close_exception
    ADD COLUMN version_no integer,
    ADD COLUMN batch_ids jsonb NOT NULL DEFAULT '[]'::jsonb;

CREATE FUNCTION reject_append_only_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only; % is not permitted', TG_TABLE_NAME, TG_OP;
END;
$$;

CREATE TRIGGER audit_event_append_only
    BEFORE UPDATE OR DELETE ON audit_event
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();
CREATE TRIGGER audit_event_no_truncate
    BEFORE TRUNCATE ON audit_event
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();
CREATE TRIGGER reference_snapshot_append_only
    BEFORE UPDATE OR DELETE ON reference_snapshot
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();
CREATE TRIGGER close_version_supersession_append_only
    BEFORE UPDATE OR DELETE ON close_version_supersession
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();
CREATE TRIGGER exception_assignment_append_only
    BEFORE UPDATE OR DELETE ON exception_assignment
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();
