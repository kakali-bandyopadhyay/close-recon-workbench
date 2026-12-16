ALTER TABLE outbox
    ADD COLUMN seq bigserial NOT NULL;

DROP INDEX ix_outbox_unpublished;
CREATE INDEX ix_outbox_unpublished ON outbox(seq) WHERE published_at IS NULL;
COMMENT ON INDEX ix_outbox_unpublished IS
    'Query: claim unpublished outbox entries in write order.';
