package dev.closerecon.service;

import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

public final class TestDb {
    private static final String RESET_SQL = "TRUNCATE audit_event, close_version_supersession, exception_assignment, "
            + "carried_item, outbox, post_close_exception, close_version, close, dq_result, break_episode, commentary, break, match, "
            + "recon_run, run_trigger, ingest_issue, manifest_conflict, ingest_message, message_conflict, "
            + "message_correction, batch_manifest, staging_position, staging_trade, staging_cash_balance, "
            + "staging_cash_movement, staging_ibor_lot, staging_abor_lot, staging_ibor_valuation, "
            + "staging_abor_position, valuation_bridge RESTART IDENTITY CASCADE";

    private TestDb() {
    }

    /** The scheduler's first poll can still hold locks when a test starts, so a lock conflict is tried again. */
    public static void reset(JdbcTemplate jdbc, PlatformTransactionManager transactionManager) {
        for (int attempt = 1; ; attempt++) {
            try {
                truncate(jdbc, transactionManager);
                return;
            } catch (PessimisticLockingFailureException conflict) {
                if (attempt == 5) throw conflict;
            }
        }
    }

    private static void truncate(JdbcTemplate jdbc, PlatformTransactionManager transactionManager) {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            jdbc.execute("SET LOCAL session_replication_role = replica");
            jdbc.execute(RESET_SQL);
        });
    }
}
