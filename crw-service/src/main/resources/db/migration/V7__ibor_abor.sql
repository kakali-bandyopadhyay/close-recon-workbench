-- Trade allocations, schema version 2.
ALTER TABLE staging_trade
    ADD COLUMN trade_time timestamptz,
    ADD COLUMN lot_ref varchar(64);

CREATE TABLE staging_ibor_lot (
    id bigserial PRIMARY KEY, source_id varchar(16) NOT NULL, message_id uuid NOT NULL,
    fund_id varchar(32) NOT NULL, as_of_date date NOT NULL,
    account_id varchar(64), security_id varchar(64), currency char(3), lot_id varchar(64),
    open_trade_date date, open_trade_time timestamptz, open_seq bigint,
    open_qty numeric(28,10), unit_cost numeric(28,10), remaining_qty numeric(28,10),
    relieved_qty_today numeric(28,10), lot_status varchar(16),
    raw_payload jsonb NOT NULL, payload_sha256 char(64) NOT NULL, topic varchar(249) NOT NULL,
    partition_no integer NOT NULL, message_offset bigint NOT NULL, late boolean NOT NULL DEFAULT false,
    received_at timestamptz NOT NULL DEFAULT now(), UNIQUE(source_id,message_id)
);
CREATE TABLE staging_abor_lot (
    id bigserial PRIMARY KEY, source_id varchar(16) NOT NULL, message_id uuid NOT NULL,
    fund_id varchar(32) NOT NULL, as_of_date date NOT NULL,
    account_id varchar(64), security_id varchar(64), currency char(3), lot_id varchar(64),
    open_trade_date date, open_trade_time timestamptz, open_seq bigint,
    open_qty numeric(28,10), unit_cost numeric(28,10), remaining_qty numeric(28,10),
    relieved_qty_today numeric(28,10), lot_status varchar(16),
    raw_payload jsonb NOT NULL, payload_sha256 char(64) NOT NULL, topic varchar(249) NOT NULL,
    partition_no integer NOT NULL, message_offset bigint NOT NULL, late boolean NOT NULL DEFAULT false,
    received_at timestamptz NOT NULL DEFAULT now(), UNIQUE(source_id,message_id)
);
CREATE TABLE staging_ibor_valuation (
    id bigserial PRIMARY KEY, source_id varchar(16) NOT NULL, message_id uuid NOT NULL,
    fund_id varchar(32) NOT NULL, as_of_date date NOT NULL,
    account_id varchar(64), security_id varchar(64), currency char(3),
    price numeric(28,10), price_source varchar(32), price_time timestamptz,
    fx_to_usd numeric(20,10), accrued_interest numeric(28,10), day_count varchar(16),
    raw_payload jsonb NOT NULL, payload_sha256 char(64) NOT NULL, topic varchar(249) NOT NULL,
    partition_no integer NOT NULL, message_offset bigint NOT NULL, late boolean NOT NULL DEFAULT false,
    received_at timestamptz NOT NULL DEFAULT now(), UNIQUE(source_id,message_id)
);
CREATE TABLE staging_abor_position (
    id bigserial PRIMARY KEY, source_id varchar(16) NOT NULL, message_id uuid NOT NULL,
    fund_id varchar(32) NOT NULL, as_of_date date NOT NULL,
    account_id varchar(64), security_id varchar(64), currency char(3),
    quantity numeric(28,10), book_cost numeric(28,10),
    price numeric(28,10), price_source varchar(32), price_time timestamptz,
    fx_to_usd numeric(20,10), accrued_interest numeric(28,10), day_count varchar(16),
    raw_payload jsonb NOT NULL, payload_sha256 char(64) NOT NULL, topic varchar(249) NOT NULL,
    partition_no integer NOT NULL, message_offset bigint NOT NULL, late boolean NOT NULL DEFAULT false,
    received_at timestamptz NOT NULL DEFAULT now(), UNIQUE(source_id,message_id)
);
CREATE INDEX ix_staging_ibor_lot_scope ON staging_ibor_lot(fund_id,as_of_date,source_id);
COMMENT ON INDEX ix_staging_ibor_lot_scope IS 'Query: load IBOR lots for a fund/date/source run.';
CREATE INDEX ix_staging_abor_lot_scope ON staging_abor_lot(fund_id,as_of_date,source_id);
COMMENT ON INDEX ix_staging_abor_lot_scope IS 'Query: load ABOR lots for a fund/date/source run.';
CREATE INDEX ix_staging_ibor_valuation_scope ON staging_ibor_valuation(fund_id,as_of_date,source_id);
COMMENT ON INDEX ix_staging_ibor_valuation_scope IS 'Query: load IBOR valuations for a fund/date/source run.';
CREATE INDEX ix_staging_abor_position_scope ON staging_abor_position(fund_id,as_of_date,source_id);
COMMENT ON INDEX ix_staging_abor_position_scope IS 'Query: load ABOR positions for a fund/date/source run.';

-- Extra immutable inputs of position-valuation and tax-lot runs.
ALTER TABLE recon_run
    ADD COLUMN security_terms_snapshot_id char(64),
    ADD COLUMN ownership_snapshot_id char(64),
    ADD CONSTRAINT chk_recon_run_book_snapshots CHECK (
        recon_type NOT IN ('R4','R5')
        OR (security_terms_snapshot_id IS NOT NULL AND ownership_snapshot_id IS NOT NULL));

-- New break attributes are nullable: existing rows, including those of locked versions, are not rewritten.
ALTER TABLE break
    ADD COLUMN detail_identity text,
    ADD COLUMN component varchar(24),
    ADD COLUMN owner_team varchar(64),
    ADD COLUMN explaining_message_ids jsonb,
    ADD COLUMN linked_break_keys jsonb;
ALTER TABLE break
    ADD CONSTRAINT chk_break_details_kind CHECK (jsonb_exists(details,'kind')) NOT VALID;

CREATE TABLE valuation_bridge (
    run_id char(64) NOT NULL REFERENCES recon_run,
    account_id varchar(64) NOT NULL, security_id varchar(64) NOT NULL, currency char(3) NOT NULL,
    available boolean NOT NULL,
    mv_ibor_usd numeric(38,10), mv_abor_usd numeric(38,10),
    qty_effect_usd numeric(38,10), price_effect_usd numeric(38,10), fx_effect_usd numeric(38,10),
    unattributed_usd numeric(38,10),
    PRIMARY KEY(run_id,account_id,security_id,currency),
    CHECK (NOT available OR (mv_ibor_usd IS NOT NULL AND mv_abor_usd IS NOT NULL
        AND qty_effect_usd IS NOT NULL AND price_effect_usd IS NOT NULL
        AND fx_effect_usd IS NOT NULL AND unattributed_usd IS NOT NULL))
);
