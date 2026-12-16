package dev.closerecon.service.runs;

import dev.closerecon.core.ageing.Episode;
import dev.closerecon.core.ageing.EpisodeProjector;
import dev.closerecon.core.ageing.RunView;
import dev.closerecon.core.model.RunStatus;
import dev.closerecon.service.FundLock;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class BreakEpisodeService {
    private final JdbcClient jdbc;
    private final FundLock fundLock;

    public BreakEpisodeService(JdbcClient jdbc, FundLock fundLock) {
        this.jdbc = jdbc;
        this.fundLock = fundLock;
    }

    @Transactional
    public void recompute(String fund, String reconType) {
        fundLock.acquire(fund);
        List<RunRow> rows = jdbc.sql("SELECT id,as_of_date,status,row_number() OVER (ORDER BY run_seq) "
                        + "FROM recon_run WHERE fund_id=:fund AND recon_type=:type ORDER BY run_seq")
                .param("fund", fund)
                .param("type", reconType)
                .query((rs, row) -> new RunRow(rs.getString(1), rs.getDate(2).toLocalDate(),
                        RunStatus.valueOf(rs.getString(3)), rs.getLong(4)))
                .list();
        Map<String, Set<String>> keysByRun = loadBreakKeys(rows);
        List<RunView> runs = rows.stream().map(row -> new RunView(row.id, row.date, row.sequence,
                row.status, keysByRun.getOrDefault(row.id, Set.of()))).toList();
        Map<LocalDate, String> lockedRuns = jdbc.sql("SELECT c.as_of_date,v.run_id FROM close c "
                        + "JOIN close_version v ON v.close_id=c.id AND v.status='LOCKED' "
                        + "WHERE c.fund_id=:fund AND c.recon_type=:type "
                        + "AND NOT EXISTS (SELECT 1 FROM close_version_supersession s "
                        + "WHERE s.close_id=c.id AND s.from_version=v.version_no)")
                .param("fund", fund)
                .param("type", reconType)
                .query((rs, row) -> Map.entry(rs.getDate(1).toLocalDate(), rs.getString(2)))
                .list().stream().collect(LinkedHashMap::new,
                        (map, entry) -> map.put(entry.getKey(), entry.getValue()), LinkedHashMap::putAll);
        List<Episode> episodes = EpisodeProjector.project(runs, lockedRuns);
        jdbc.sql("DELETE FROM break_episode WHERE fund_id=:fund AND recon_type=:type")
                .param("fund", fund)
                .param("type", reconType)
                .update();
        for (Episode episode : episodes) {
            jdbc.sql("INSERT INTO break_episode(id,break_key,episode_no,first_seen,last_seen,resolved_on,status,"
                            + "fund_id,recon_type) VALUES (:id,:key,:number,:first,:last,:resolved,:status,:fund,:type)")
                    .param("id", UUID.randomUUID())
                    .param("key", episode.breakKey())
                    .param("number", episode.episodeNo())
                    .param("first", episode.firstSeen())
                    .param("last", episode.lastSeen())
                    .param("resolved", episode.resolvedOn())
                    .param("status", episode.status().name())
                    .param("fund", fund)
                    .param("type", reconType)
                    .update();
        }
    }

    private Map<String, Set<String>> loadBreakKeys(List<RunRow> runs) {
        Map<String, Set<String>> keys = new HashMap<>();
        for (RunRow run : runs) {
            List<String> values = jdbc.sql("SELECT DISTINCT break_key FROM break WHERE run_id=:run ORDER BY break_key")
                    .param("run", run.id)
                    .query(String.class)
                    .list();
            keys.put(run.id, Set.copyOf(values));
        }
        return keys;
    }

    private record RunRow(String id, LocalDate date, RunStatus status, long sequence) {
    }
}
