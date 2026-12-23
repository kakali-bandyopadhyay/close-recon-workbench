package dev.closerecon.service.runs;

import dev.closerecon.core.ageing.Episode;
import dev.closerecon.core.ageing.EpisodeStatus;
import dev.closerecon.core.ageing.OverdueTiming;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReasonCode;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class EffectiveBreakTiming {
  private final JdbcClient jdbc;
  private final BusinessCalendar calendar;

  public EffectiveBreakTiming(JdbcClient jdbc, BusinessCalendar calendar) {
    this.jdbc = jdbc;
    this.calendar = calendar;
  }

  public String effectiveRunId(String fund, String type, LocalDate date) {
    return jdbc.sql("SELECT COALESCE((SELECT cv.run_id FROM close c JOIN close_version cv "
            + "ON cv.close_id=c.id WHERE c.fund_id=:fund AND c.recon_type=:type AND c.as_of_date=:date "
            + "AND cv.status='LOCKED' AND NOT EXISTS(SELECT 1 FROM close_version_supersession s "
            + "WHERE s.close_id=c.id AND s.from_version=cv.version_no) ORDER BY cv.version_no DESC LIMIT 1), "
            + "(SELECT id FROM recon_run WHERE fund_id=:fund AND recon_type=:type AND as_of_date=:date "
            + "AND status='COMPLETE' ORDER BY run_seq DESC LIMIT 1), "
            + "(SELECT id FROM recon_run WHERE fund_id=:fund AND recon_type=:type AND as_of_date=:date "
            + "ORDER BY run_seq DESC LIMIT 1))")
        .param("fund", fund).param("type", type).param("date", date)
        .query(String.class).optional().orElse(null);
  }

  public Map<String, Boolean> overdueTiming(String fund, String type, LocalDate asOf, List<String> breakKeys) {
    Map<String, Boolean> result = new HashMap<>();
    breakKeys.forEach(key -> result.put(key, false));
    if (!"R4".equals(type) || breakKeys.isEmpty()) return Map.copyOf(result);
    jdbc.sql("SELECT ep.break_key,ep.episode_no,ep.first_seen,ep.last_seen,ep.resolved_on,ep.status,b.reason_code "
            + "FROM break_episode ep JOIN LATERAL (SELECT COALESCE((SELECT cv.run_id FROM close c "
            + "JOIN close_version cv ON cv.close_id=c.id WHERE c.fund_id=ep.fund_id "
            + "AND c.recon_type=ep.recon_type AND c.as_of_date=ep.first_seen AND cv.status='LOCKED' "
            + "AND NOT EXISTS(SELECT 1 FROM close_version_supersession s WHERE s.close_id=c.id "
            + "AND s.from_version=cv.version_no) ORDER BY cv.version_no DESC LIMIT 1), "
            + "(SELECT id FROM recon_run WHERE fund_id=ep.fund_id AND recon_type=ep.recon_type "
            + "AND as_of_date=ep.first_seen AND status='COMPLETE' ORDER BY run_seq DESC LIMIT 1), "
            + "(SELECT id FROM recon_run WHERE fund_id=ep.fund_id AND recon_type=ep.recon_type "
            + "AND as_of_date=ep.first_seen ORDER BY run_seq DESC LIMIT 1)) AS run_id) er ON true "
            + "JOIN break b ON b.run_id=er.run_id AND b.break_key=ep.break_key "
            + "WHERE ep.fund_id=:fund AND ep.recon_type=:type AND ep.first_seen<=:date "
            + "AND (ep.resolved_on IS NULL OR ep.resolved_on>:date) AND ep.break_key IN (:keys)")
        .param("fund", fund).param("type", type).param("date", asOf).param("keys", breakKeys)
        .query((rs, row) -> new TimingRow(rs.getString(1),
            new Episode(rs.getString(1), rs.getInt(2), rs.getDate(3).toLocalDate(), rs.getDate(4).toLocalDate(),
                rs.getDate(5) == null ? null : rs.getDate(5).toLocalDate(), EpisodeStatus.valueOf(rs.getString(6))),
            ReasonCode.valueOf(rs.getString(7))))
        .list().forEach(row -> result.put(row.key(), OverdueTiming.isOverdue(row.episode(), row.reason(), asOf, calendar)));
    return Map.copyOf(result);
  }

  private record TimingRow(String key, Episode episode, ReasonCode reason) {}
}
