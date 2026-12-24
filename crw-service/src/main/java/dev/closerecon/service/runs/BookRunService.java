package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.dq.DqResult;
import dev.closerecon.core.match.BookBreak;
import dev.closerecon.core.match.Match;
import dev.closerecon.core.match.MatchResult;
import dev.closerecon.core.model.FeedRecord;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.signoff.UsdEffectStatus;
import dev.closerecon.core.valuation.ValuationBridge;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class BookRunService {
  private final JdbcClient jdbc;
  private final ActiveSetLoader activeSets;
  private final RunReferenceDataLoader references;
  private final ObjectMapper json;
  private final MeterRegistry meters;

  public BookRunService(
      JdbcClient jdbc,
      ActiveSetLoader activeSets,
      RunReferenceDataLoader references,
      ObjectMapper json,
      MeterRegistry meters) {
    this.jdbc = jdbc;
    this.activeSets = activeSets;
    this.references = references;
    this.json = json;
    this.meters = meters;
  }

  public MatchResult run(String runId, String fund, String typeName, LocalDate date,
      List<String> sources) {
    var refs = references.load(runId);
    var active = activeSets.load(fund, date, sources);
    ReconType type = ReconType.valueOf(typeName);
    var previous = activeSets.load(fund, refs.matchContext().calendar().previousBusinessDay(date), sources);
    BookCalculation result = BookCalculation.calculate(type, fund, date, active, previous, refs);
    persistBridges(runId, result.bridges());
    for (var warning : result.warnings())
      insertDq(runId, fund, typeName, date, warning.code(), "WARNING", 1, List.of(warning.messageId()),
          Map.of("messageId", warning.messageId(), "code", warning.code()));
    for (DqResult check : result.checks())
      insertDq(runId, fund, typeName, date, check.code(), check.severity().name(), check.count(),
          check.sampleIds(), check.details());
    result.matches().forEach(match -> insertMatch(runId, match));
    for (var valued : result.breaks()) {
      insertBreak(runId, fund, typeName, date, valued);
      meters.counter("crw.breaks.created", "reason", valued.row().core().reason().name()).increment();
    }
    return new MatchResult(result.matches(), result.breaks().stream().map(valued -> valued.row().core()).toList());
  }

  static List<TradeRecord> filterExcludedBucketSells(List<TradeRecord> rows, Set<String> excluded) {
    return rows.stream().filter(row -> !"SELL".equals(row.side())
        || !excluded.contains(key(row.sourceRecord()))).toList();
  }

  private static String key(FeedRecord record) {
    return record.accountId() + "|" + record.securityId() + "|" + record.currency();
  }

  private void persistBridges(String runId, List<ValuationBridge> bridges) {
    for (var row : bridges) {
      jdbc.sql("INSERT INTO valuation_bridge(run_id,account_id,security_id,currency,available,"
              + "mv_ibor_usd,mv_abor_usd,qty_effect_usd,price_effect_usd,fx_effect_usd,unattributed_usd) "
              + "VALUES (:run,:account,:security,:ccy,:available,:mi,:ma,:qty,:price,:fx,:unattributed)")
        .param("run", runId).param("account", row.accountId()).param("security", row.securityId()).param("ccy", row.ccy())
        .param("available", row.available()).param("mi", row.mvIborUsd()).param("ma", row.mvAborUsd())
        .param("qty", row.qtyEffectUsd()).param("price", row.priceEffectUsd()).param("fx", row.fxEffectUsd())
        .param("unattributed", row.unattributedUsd()).update();
    }
  }

  private void insertMatch(String runId, Match match) {
    jdbc.sql("INSERT INTO match(id,run_id,match_type,internal_ids,external_ids,differences) "
            + "VALUES (:id,:run,:type,CAST(:internal AS jsonb),CAST(:external AS jsonb),CAST(:diff AS jsonb))")
        .param("id", UUID.randomUUID()).param("run", runId).param("type", match.pass().name())
        .param("internal", writeJson(match.internalIds())).param("external", writeJson(match.externalIds()))
        .param("diff", writeJson(Map.of("score", match.score() == null ? "" : match.score(), "warnings", match.warnings()))).update();
  }
  private void insertDq(String runId, String fund, String type, LocalDate date, String code,
      String severity, long count, List<String> samples, Map<String, Object> details) {
    jdbc.sql("INSERT INTO dq_result(id,run_id,fund_id,as_of_date,recon_type,origin,code,severity,item_count,"
            + "sample_ids,details) VALUES (:id,:run,:fund,:date,:type,'RUN',:code,:severity,:count,"
            + "CAST(:samples AS jsonb),CAST(:details AS jsonb))")
        .param("id", UUID.randomUUID()).param("run", runId).param("fund", fund).param("date", date)
        .param("type", type).param("code", code).param("severity", severity).param("count", count)
        .param("samples", writeJson(samples)).param("details", writeJson(details)).update();
  }
  private void insertBreak(String runId, String fund, String type, LocalDate date,
      BookCalculation.ValuedBreak valued) {
    BookBreak row = valued.row();
    UsdEffect.Result effect = valued.effect();
    var core = row.core();
    Map<String, Object> details = new LinkedHashMap<>(row.details());
    details.put("kind", type + "." + core.reason().name());
    details.put("pass", core.pass().name());
    if (core.explained() != null) details.put("explained", core.explained());
    BigDecimal materiality = effect.status() == UsdEffectStatus.COMPUTED ? effect.usdEffect().abs() : null;
    jdbc.sql("INSERT INTO break(id,run_id,break_key,reason_code,fund_id,account_id,security_or_ref,details,"
            + "recon_type,as_of_date,secondary_reasons,internal_ids,external_ids,signed_diff,materiality_usd,"
            + "usd_effect,usd_effect_status,as_of_ccy,detail_identity,component,owner_team,"
            + "explaining_message_ids,linked_break_keys) VALUES (:id,:run,:key,:reason,:fund,:account,:ref,"
            + "CAST(:details AS jsonb),:type,:date,CAST(:secondary AS jsonb),CAST(:internal AS jsonb),"
            + "CAST(:external AS jsonb),:diff,:materiality,:effect,:effectStatus,:ccy,:identity,:component,"
            + ":owner,CAST(:explaining AS jsonb),CAST(:linked AS jsonb))")
        .param("id", UUID.randomUUID()).param("run", runId).param("key", core.breakKey())
        .param("reason", core.reason().name()).param("fund", fund).param("account", core.accountId())
        .param("ref", core.securityOrRef()).param("details", writeJson(details)).param("type", type).param("date", date)
        .param("secondary", writeJson(core.secondary().stream().map(Enum::name).toList()))
        .param("internal", writeJson(core.internalIds())).param("external", writeJson(core.externalIds()))
        .param("diff", core.signedDiff()).param("materiality", materiality).param("effect", effect.usdEffect())
        .param("effectStatus", effect.status().name()).param("ccy", core.ccy()).param("identity", row.detailIdentity())
        .param("component", row.component()).param("owner", valued.owner()).param("explaining", writeJson(row.explainingMessageIds()))
        .param("linked", writeJson(row.linkedBreakKeys())).update();
  }

  private String writeJson(Object value) {
    try { return json.writeValueAsString(value); }
    catch (Exception e) { throw new IllegalStateException("Could not encode book result", e); }
  }
}
