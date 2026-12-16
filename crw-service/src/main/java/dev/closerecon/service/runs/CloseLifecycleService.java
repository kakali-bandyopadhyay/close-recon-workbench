package dev.closerecon.service.runs;

import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.Close;
import dev.closerecon.core.signoff.CloseKey;
import dev.closerecon.core.signoff.CloseState;
import dev.closerecon.core.signoff.CloseVersion;
import dev.closerecon.core.signoff.Outcome;
import dev.closerecon.core.signoff.Supersession;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class CloseLifecycleService {
    private final JdbcClient jdbc;
    private final LifecyclePersistence persistence;

    public CloseLifecycleService(JdbcClient jdbc, LifecyclePersistence persistence) {
        this.jdbc = jdbc;
        this.persistence = persistence;
    }

    public boolean isLocked(String fund, String reconType, LocalDate date) {
        Optional<UUID> closeId = jdbc.sql("SELECT id FROM close WHERE fund_id=:fund AND recon_type=:type AND as_of_date=:date")
                .param("fund", fund)
                .param("type", reconType)
                .param("date", date)
                .query(UUID.class)
                .optional();
        return closeId.map(id -> load(id, false).isLocked()).orElse(false);
    }

    public UUID onRun(String fund, String reconType, LocalDate date, String runId) {
        CloseKey key = new CloseKey(fund, ReconType.valueOf(reconType), date);
        jdbc.sql("INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (:id,:fund,:type,:date) "
                        + "ON CONFLICT(fund_id,recon_type,as_of_date) DO NOTHING")
                .param("id", UUID.randomUUID())
                .param("fund", fund)
                .param("type", reconType)
                .param("date", date)
                .update();
        UUID closeId = jdbc.sql("SELECT id FROM close WHERE fund_id=:fund AND recon_type=:type AND as_of_date=:date FOR UPDATE")
                .param("fund", fund)
                .param("type", reconType)
                .param("date", date)
                .query(UUID.class)
                .single();
        Close existing = load(closeId, false);
        Outcome outcome = existing.versions().isEmpty()
                ? Close.open(key, runId)
                : existing.onNewRun(runId);
        persistence.persistOutcome(closeId, outcome, LifecyclePersistence.eventKey(fund, reconType, date));
        return closeId;
    }

    public Close load(UUID closeId, boolean lockRows) {
        String suffix = lockRows ? " FOR UPDATE" : "";
        CloseKey key = jdbc.sql("SELECT fund_id,recon_type,as_of_date FROM close WHERE id=:id" + suffix)
                .param("id", closeId)
                .query((rs, row) -> new CloseKey(rs.getString(1), ReconType.valueOf(rs.getString(2)),
                        rs.getDate(3).toLocalDate()))
                .single();
        List<CloseVersion> versions = jdbc.sql("SELECT version_no,run_id,status,reopen,reopen_reason,preparer,reviewer,approver "
                        + "FROM close_version WHERE close_id=:id ORDER BY version_no" + suffix)
                .param("id", closeId)
                .query((rs, row) -> new CloseVersion(rs.getInt(1), rs.getString(2), CloseState.valueOf(rs.getString(3)),
                        rs.getBoolean(4), rs.getString(5), rs.getString(6), rs.getString(7), rs.getString(8)))
                .list();
        List<Supersession> supersessions = jdbc.sql("SELECT from_version,to_version,reason,actor "
                        + "FROM close_version_supersession WHERE close_id=:id ORDER BY id")
                .param("id", closeId)
                .query((rs, row) -> new Supersession(rs.getInt(1), rs.getInt(2), rs.getString(3), rs.getString(4)))
                .list();
        return Close.restore(key, versions, supersessions);
    }
}
