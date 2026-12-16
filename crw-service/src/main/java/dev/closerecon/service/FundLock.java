package dev.closerecon.service;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
public class FundLock {
    private final JdbcClient jdbc;

    public FundLock(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void acquire(String fundId) {
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended('fund:' || :fund,0))")
                .param("fund", fundId)
                .query((rs, row) -> rs.getObject(1))
                .single();
    }
}
