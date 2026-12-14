ALTER TABLE close_version
    ADD COLUMN reopen boolean NOT NULL DEFAULT false,
    ADD COLUMN reopen_reason text;

ALTER TABLE break
    ADD COLUMN usd_effect numeric(28,10),
    ADD COLUMN usd_effect_status varchar(16),
    ADD COLUMN as_of_ccy char(3);

ALTER TABLE break
    ADD CONSTRAINT chk_break_usd_effect_status
    CHECK (usd_effect_status IN ('COMPUTED','INPUT_INVALID','NOT_APPLICABLE'));

ALTER TABLE post_close_exception
    ADD COLUMN origin_close_id uuid REFERENCES close,
    ADD COLUMN disposition varchar(24),
    ADD COLUMN disposed_by varchar(64),
    ADD COLUMN disposed_at timestamptz,
    ADD COLUMN version bigint NOT NULL DEFAULT 0;

UPDATE post_close_exception
SET origin_close_id = close_id
WHERE origin_close_id IS NULL;

ALTER TABLE post_close_exception
    ALTER COLUMN origin_close_id SET NOT NULL;

ALTER TABLE post_close_exception
    ADD CONSTRAINT chk_post_close_exception_disposition
    CHECK (disposition IS NULL OR disposition IN ('ACCEPT_NEXT_DAY','REOPEN'));

CREATE TABLE carried_item (
    id uuid PRIMARY KEY,
    exception_id uuid NOT NULL REFERENCES post_close_exception(id),
    from_close_id uuid NOT NULL REFERENCES close(id),
    from_version integer NOT NULL,
    to_close_id uuid NOT NULL REFERENCES close(id),
    reason varchar(32) NOT NULL CHECK (reason = 'LATE_DATA_ACCEPTED'),
    details jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    actor varchar(64) NOT NULL
);

CREATE INDEX ix_carried_item_to_close ON carried_item(to_close_id,created_at,id);
COMMENT ON INDEX ix_carried_item_to_close IS
    'Query: list carried items assigned to a close in creation order.';

CREATE TRIGGER carried_item_append_only
    BEFORE UPDATE OR DELETE ON carried_item
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER carried_item_no_truncate
    BEFORE TRUNCATE ON carried_item
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

ALTER TABLE outbox
    ADD COLUMN event_key varchar(128),
    ADD COLUMN attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN last_error text;

UPDATE outbox
SET event_key = COALESCE(
    (SELECT c.fund_id || '|' || c.recon_type || '|' || c.as_of_date
     FROM close c
     WHERE c.id::text = outbox.aggregate_id),
    'legacy|' || aggregate_type || '|' || aggregate_id)
WHERE event_key IS NULL;

ALTER TABLE outbox
    ALTER COLUMN event_key SET NOT NULL;

DROP INDEX ix_outbox_unpublished;
CREATE INDEX ix_outbox_unpublished ON outbox(created_at,id) WHERE published_at IS NULL;
COMMENT ON INDEX ix_outbox_unpublished IS
    'Query: claim unpublished outbox entries in creation and identifier order.';

ALTER TABLE audit_event
    ADD CONSTRAINT uq_audit_event_close_prev_hash UNIQUE NULLS NOT DISTINCT(close_id,prev_hash);
COMMENT ON INDEX uq_audit_event_close_prev_hash IS
    'Query: prevent concurrent writers from extending the same close audit chain tip.';
