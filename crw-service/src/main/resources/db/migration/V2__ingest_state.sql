CREATE TABLE ingest_message (
    source_id varchar(16) NOT NULL,
    message_id uuid NOT NULL,
    record_type varchar(32) NOT NULL,
    fund_id varchar(32) NOT NULL,
    as_of_date date NOT NULL,
    batch_id uuid NOT NULL,
    action varchar(16),
    corrects uuid,
    payload_sha256 char(64) NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    late boolean NOT NULL DEFAULT false,
    topic varchar(249) NOT NULL,
    partition_no integer NOT NULL,
    message_offset bigint NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id,message_id)
);
COMMENT ON TABLE ingest_message IS 'Cross-table message idempotency and batch membership ledger.';
CREATE INDEX ix_ingest_message_batch ON ingest_message(fund_id,as_of_date,source_id,batch_id);
COMMENT ON INDEX ix_ingest_message_batch IS 'Query: count and hash received records by fund/date/source/batch.';
CREATE INDEX ix_ingest_message_correction ON ingest_message(source_id,corrects);
COMMENT ON INDEX ix_ingest_message_correction IS 'Query: find originals and forks for a correction id.';

ALTER TABLE message_conflict ADD COLUMN identity_hash char(64) NOT NULL DEFAULT repeat('0',64);
CREATE UNIQUE INDEX uq_message_conflict_identity ON message_conflict(source_id,message_id,conflicting_sha256,identity_hash);
COMMENT ON INDEX uq_message_conflict_identity IS 'Query: deduplicate message conflicts by payload and envelope identity.';

ALTER TABLE batch_manifest ADD CONSTRAINT chk_batch_manifest_status CHECK (status IN ('RECEIVED','COMPLETE','MISMATCH'));

CREATE TABLE manifest_conflict (
    id bigserial PRIMARY KEY,
    source_id varchar(16) NOT NULL,
    fund_id varchar(32) NOT NULL,
    as_of_date date NOT NULL,
    batch_seq integer NOT NULL,
    batch_id uuid NOT NULL,
    raw_manifest jsonb NOT NULL,
    reason varchar(32) NOT NULL,
    detected_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_manifest_conflict_scope ON manifest_conflict(source_id,fund_id,as_of_date,batch_seq);
COMMENT ON INDEX ix_manifest_conflict_scope IS 'Query: inspect conflicting manifests by source/fund/date/sequence.';

CREATE TABLE ingest_issue (
    id uuid PRIMARY KEY,
    code varchar(48) NOT NULL,
    severity varchar(16) NOT NULL,
    source_id varchar(16) NOT NULL,
    fund_id varchar(32) NOT NULL,
    as_of_date date NOT NULL,
    recon_type varchar(8),
    batch_id uuid,
    scope_key text NOT NULL,
    message_ids jsonb NOT NULL DEFAULT '[]'::jsonb,
    details jsonb NOT NULL DEFAULT '{}'::jsonb,
    status varchar(16) NOT NULL CHECK (status IN ('OPEN','CLEARED')),
    raised_at timestamptz NOT NULL DEFAULT now(),
    cleared_at timestamptz,
    CHECK ((status='OPEN' AND cleared_at IS NULL) OR (status='CLEARED' AND cleared_at IS NOT NULL))
);
CREATE UNIQUE INDEX uq_ingest_issue_open ON ingest_issue(code,scope_key) WHERE status='OPEN';
COMMENT ON INDEX uq_ingest_issue_open IS 'Query: ensure one open issue per code and scope.';
CREATE INDEX ix_ingest_issue_fund_date_status ON ingest_issue(fund_id,as_of_date,status);
COMMENT ON INDEX ix_ingest_issue_fund_date_status IS 'Query: list open issues for a fund/date.';

CREATE TABLE run_trigger (
    id uuid PRIMARY KEY,
    fund_id varchar(32) NOT NULL,
    recon_type varchar(8) NOT NULL,
    as_of_date date NOT NULL,
    kind varchar(24) NOT NULL CHECK (kind IN ('COMPLETE','CUTOFF_INCOMPLETE')),
    input_digest char(64) NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    source_states jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    consumed_at timestamptz
);
CREATE INDEX ix_run_trigger_pending ON run_trigger(created_at) WHERE consumed_at IS NULL;
COMMENT ON INDEX ix_run_trigger_pending IS 'Query: claim unconsumed run triggers in creation order.';
CREATE UNIQUE INDEX uq_run_trigger_digest ON run_trigger(fund_id,recon_type,as_of_date,kind,input_digest);
COMMENT ON INDEX uq_run_trigger_digest IS 'Query: make trigger creation idempotent for each input digest.';
