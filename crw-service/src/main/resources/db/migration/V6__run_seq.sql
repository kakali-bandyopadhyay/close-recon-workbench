ALTER TABLE recon_run ADD COLUMN run_seq bigserial NOT NULL;

CREATE INDEX ix_recon_run_fund_type_date_seq
    ON recon_run(fund_id,recon_type,as_of_date,run_seq DESC);
COMMENT ON INDEX ix_recon_run_fund_type_date_seq IS
    'Query: find the latest run for a fund, reconciliation type and date by run sequence.';
