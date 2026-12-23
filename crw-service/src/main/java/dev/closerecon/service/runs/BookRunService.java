package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.dq.BookChecks;
import dev.closerecon.core.dq.DqResult;
import dev.closerecon.core.lots.ReliefMethod;
import dev.closerecon.core.lots.ReliefPolicy;
import dev.closerecon.core.lots.TaxLotInput;
import dev.closerecon.core.lots.TaxLotReconciler;
import dev.closerecon.core.match.BookBreak;
import dev.closerecon.core.match.Match;
import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.match.MatchResult;
import dev.closerecon.core.match.Side;
import dev.closerecon.core.model.AborPositionRecord;
import dev.closerecon.core.model.FeedRecord;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.signoff.UsdEffectStatus;
import dev.closerecon.core.valuation.PositionValuationInput;
import dev.closerecon.core.valuation.PositionValuationReconciler;
import dev.closerecon.core.valuation.ValuationBridge;
import dev.closerecon.service.ingest.IngestConfiguration.FundSources;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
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
    var fundSources = refs.expectedSources().fund(fund);
    if (fundSources == null) throw new IllegalStateException("Expected-sources snapshot has no fund " + fund);
    ReconType type = ReconType.valueOf(typeName);
    List<DqResult> dq = new ArrayList<>();
    List<LotRecord> resolvedAborLots = active.aborLots().stream()
        .map(lot -> withSecurity(lot, refs.matchContext().xref().resolve("ABOR", lot.sourceRecord().securityId()).orElse(null)))
        .toList();
    List<AborPositionRecord> resolvedAborPositions = active.aborPositions().stream()
        .map(position -> withSecurity(position, refs.matchContext().xref().resolve("ABOR", position.sourceRecord().securityId()).orElse(null)))
        .toList();
    dq.addAll(BookChecks.lotOpenInvariant("IBOR", active.iborLots(), date));
    dq.addAll(BookChecks.lotSequenceInvalid("IBOR", active.iborLots()));
    dq.addAll(BookChecks.lotOpenInvariant("ABOR", resolvedAborLots, date));
    dq.addAll(BookChecks.lotSequenceInvalid("ABOR", resolvedAborLots));
    dq.addAll(BookChecks.lotReliefSum(active.iborLots(), active.trades()));
    if (type == ReconType.R4) {
      dq.addAll(BookChecks.lotPositionIntegrity("IBOR", active.iborLots(), active.positions()));
      dq.addAll(BookChecks.aborLotPositionIntegrity(resolvedAborLots, resolvedAborPositions));
      dq.addAll(BookChecks.iborValuationOrphan(active.iborValuations(), active.positions()));
      dq.addAll(BookChecks.missingSecurityTerms(active.iborValuations(), refs.bondSecurities(), refs.securityTerms().keySet()));
      dq.addAll(BookChecks.missingSecurityTermsForAbor(resolvedAborPositions, refs.bondSecurities(), refs.securityTerms().keySet()));
    } else {
      dq.addAll(BookChecks.aborLotPositionIntegrity(resolvedAborLots, resolvedAborPositions));
    }

    Set<String> excluded = new HashSet<>();
    List<BookBreak> breaks;
    List<Match> matches;
    if (type == ReconType.R4) {
      List<String> duplicate = BookChecks.r4DuplicateKeys(
          active.positions(), active.iborValuations(), resolvedAborPositions);
      excluded.addAll(duplicate);
      if (!duplicate.isEmpty()) dq.add(new DqResult("R4_KEY_DUPLICATE",
          dev.closerecon.core.model.DqSeverity.BLOCKING, duplicate.size(), duplicate.stream().limit(10).toList(),
          Map.of("excludedKeys", duplicate)));
      dq.addAll(stalePriceResults(active, fund, date, sources, refs));
      ActiveSet filtered = filterR4(active, excluded, refs.matchContext().xref());
      var result = PositionValuationReconciler.reconcile(new PositionValuationInput(fund, date,
          filtered.positions(), filtered.iborValuations(), filtered.aborPositions(), filtered.trades(),
          date.atTime(fundSources.aborTradeCutoff()).toInstant(ZoneOffset.UTC), refs.securityTerms()),
          refs.matchContext());
      matches = result.matches();
      breaks = result.breaks();
      persistBridges(runId, result.bridges());
    } else {
      List<String> duplicateIborLots = BookChecks.excludedR5DuplicateLotBuckets(active.iborLots());
      List<String> duplicateAborLots = BookChecks.excludedR5DuplicateLotBuckets(resolvedAborLots);
      List<String> duplicateAborPositions = BookChecks.duplicateAborPositionKeys(resolvedAborPositions);
      excluded.addAll(duplicateIborLots);
      excluded.addAll(duplicateAborLots);
      excluded.addAll(duplicateAborPositions);
      if (!duplicateAborPositions.isEmpty()) dq.add(new DqResult("R4_KEY_DUPLICATE",
          dev.closerecon.core.model.DqSeverity.BLOCKING, duplicateAborPositions.size(),
          duplicateAborPositions.stream().limit(10).toList(), Map.of("excludedKeys", duplicateAborPositions)));
      dq.addAll(stalePriceResults(active, fund, date, sources, refs));
      ReliefPolicy policy = reliefPolicy(fundSources);
      var result = TaxLotReconciler.reconcile(new TaxLotInput(fund, date,
          filterLots(active.iborLots(), excluded), filterAborLots(active.aborLots(), excluded, refs.matchContext().xref()),
          filterAborPositions(active.aborPositions(), excluded, refs.matchContext().xref()),
          filterExcludedBucketSells(active.trades(), excluded), policy), refs.matchContext());
      matches = result.matches();
      breaks = result.breaks();
      Set<String> warningKeys = new HashSet<>();
      for (var warning : result.warnings()) {
        if (!warningKeys.add(warning.messageId() + "|" + warning.code())) continue;
        insertDq(runId, fund, typeName, date, warning.code(), "WARNING", 1,
            List.of(warning.messageId()), Map.of("messageId", warning.messageId(), "code", warning.code()));
      }
    }
    for (DqResult result : dq) insertDq(runId, fund, typeName, date, result.code(), result.severity().name(),
        result.count(), result.sampleIds(), result.details());
    matches.forEach(match -> insertMatch(runId, match));
    Map<String, MatchRecord> records = records(active, type);
    Map<String, UsdEffect.PositionValue> iborValues = type == ReconType.R4
        ? iborValues(active) : Map.of();
    Map<String, UsdEffect.PositionValue> aborValues = type == ReconType.R4
        ? aborValues(active) : Map.of();
    for (BookBreak bookBreak : breaks) {
      UsdEffect.Result effect = effect(type, bookBreak, records, iborValues, aborValues, refs, date);
      insertBreak(runId, fund, typeName, date, bookBreak, effect, refs.owners());
      meters.counter("crw.breaks.created", "reason", bookBreak.core().reason().name()).increment();
    }
    return new MatchResult(matches, breaks.stream().map(BookBreak::core).toList());
  }

  private List<DqResult> stalePriceResults(ActiveSet current, String fund, LocalDate date,
      List<String> sources, RunReferenceDataLoader.LoadedReferences refs) {
    LocalDate previousDate = refs.matchContext().calendar().previousBusinessDay(date);
    ActiveSet previous = activeSets.load(fund, previousDate, sources);
    Map<String, BookChecks.PriceObservation> iborNow = new HashMap<>(), iborPrevious = new HashMap<>();
    Map<String, BookChecks.PriceObservation> aborNow = new HashMap<>(), aborPrevious = new HashMap<>();
    current.iborValuations().forEach(row -> iborNow.put(key(row.sourceRecord()),
        new BookChecks.PriceObservation(row.price(), row.priceTime())));
    previous.iborValuations().forEach(row -> iborPrevious.put(key(row.sourceRecord()),
        new BookChecks.PriceObservation(row.price(), row.priceTime())));
    current.aborPositions().forEach(row -> aborNow.put(resolvedKey(row.sourceRecord(), refs.matchContext().xref()),
        new BookChecks.PriceObservation(row.price(), row.priceTime())));
    previous.aborPositions().forEach(row -> aborPrevious.put(resolvedKey(row.sourceRecord(), refs.matchContext().xref()),
        new BookChecks.PriceObservation(row.price(), row.priceTime())));
    List<DqResult> result = new ArrayList<>();
    result.addAll(BookChecks.stalePrice("IBOR", iborNow, iborPrevious));
    result.addAll(BookChecks.stalePrice("ABOR", aborNow, aborPrevious));
    return result;
  }

  private ActiveSet filterR4(ActiveSet active, Set<String> excluded,
      dev.closerecon.core.match.SecurityXref xref) {
    return new ActiveSet(active.positions().stream().filter(row -> !excluded.contains(key(row.sourceRecord()))).toList(),
        active.trades(), active.cashBalances(), active.cashMovements(), active.iborLots(), active.aborLots(),
        active.iborValuations().stream().filter(row -> !excluded.contains(key(row.sourceRecord()))).toList(),
        active.aborPositions().stream().filter(row -> !excluded.contains(resolvedKey(row.sourceRecord(), xref))).toList(),
        active.dqRecords(), active.excludedMessageIds(), active.blockingIssues());
  }

  private List<LotRecord> filterLots(List<LotRecord> rows, Set<String> excluded) {
    return rows.stream().filter(row -> !excluded.contains(key(row.sourceRecord()))).toList();
  }

  private List<LotRecord> filterAborLots(List<LotRecord> rows, Set<String> excluded,
      dev.closerecon.core.match.SecurityXref xref) {
    return rows.stream().filter(row -> !excluded.contains(resolvedKey(row.sourceRecord(), xref))).toList();
  }

  private List<AborPositionRecord> filterAborPositions(List<AborPositionRecord> rows, Set<String> excluded,
      dev.closerecon.core.match.SecurityXref xref) {
    return rows.stream().filter(row -> !excluded.contains(resolvedKey(row.sourceRecord(), xref))).toList();
  }

  static List<TradeRecord> filterExcludedBucketSells(List<TradeRecord> rows, Set<String> excluded) {
    return rows.stream().filter(row -> !"SELL".equals(row.side())
        || !excluded.contains(key(row.sourceRecord()))).toList();
  }

  private static String key(FeedRecord record) {
    return record.accountId() + "|" + record.securityId() + "|" + record.currency();
  }

  private String resolvedKey(FeedRecord record, dev.closerecon.core.match.SecurityXref xref) {
    String security = xref.resolve("ABOR", record.securityId()).orElse(null);
    return record.accountId() + "|" + (security == null ? record.securityId() : security) + "|" + record.currency();
  }

  private LotRecord withSecurity(LotRecord lot, String security) {
    return new LotRecord(withSecurity(lot.sourceRecord(), security), lot.lotId(), lot.openTradeDate(),
        lot.openTradeTime(), lot.openSeq(), lot.openQty(), lot.unitCost(), lot.remainingQty(),
        lot.relievedQtyToday(), lot.status());
  }

  private AborPositionRecord withSecurity(AborPositionRecord position, String security) {
    return new AborPositionRecord(withSecurity(position.sourceRecord(), security), position.quantity(),
        position.bookCost(), position.price(), position.priceSource(), position.priceTime(),
        position.fxToUsd(), position.accruedInterest(), position.dayCount());
  }

  private FeedRecord withSecurity(FeedRecord record, String security) {
    return new FeedRecord(record.identity(), record.source(), record.fundId(), record.asOfDate(),
        record.recordType(), record.accountId(), security == null ? record.securityId() : security,
        record.currency(), record.rawPayload(), record.batchId());
  }

  private ReliefPolicy reliefPolicy(FundSources fund) {
    var config = fund.reliefMethods();
    Map<String, ReliefMethod> ibor = new HashMap<>(), abor = new HashMap<>();
    for (var override : config.overrides()) {
      if (override.ibor() != null) ibor.put(override.security(), override.ibor());
      if (override.abor() != null) abor.put(override.security(), override.abor());
    }
    return new ReliefPolicy(config.ibor(), config.abor(), ibor, abor);
  }

  private Map<String, MatchRecord> records(ActiveSet active, ReconType type) {
    Map<String, MatchRecord> records = new HashMap<>();
    if (type == ReconType.R4) {
      active.positions().forEach(row -> records.put(row.sourceRecord().identity().messageId().toString(),
          MatchRecord.of(row, Side.INT)));
      active.aborPositions().forEach(row -> records.put(row.sourceRecord().identity().messageId().toString(),
          MatchRecord.of(row)));
    } else {
      active.iborLots().forEach(row -> records.put("I:" + row.lotId(), MatchRecord.of(row, Side.INT)));
      active.aborLots().forEach(row -> records.put("A:" + row.lotId(), MatchRecord.of(row, Side.EXT)));
    }
    return records;
  }
  private Map<String, UsdEffect.PositionValue> iborValues(ActiveSet active) {
    Map<String, IborValuationRecord> valuations = new HashMap<>();
    active.iborValuations().forEach(row -> valuations.put(key(row.sourceRecord()), row));
    Map<String, UsdEffect.PositionValue> values = new HashMap<>();
    for (PositionRecord position : active.positions()) {
      IborValuationRecord valuation = valuations.get(key(position.sourceRecord()));
      if (valuation != null) values.put(position.sourceRecord().identity().messageId().toString(),
          new UsdEffect.PositionValue(position.quantity(), valuation.price(), valuation.fxToUsd()));
    }
    return values;
  }

  private Map<String, UsdEffect.PositionValue> aborValues(ActiveSet active) {
    Map<String, UsdEffect.PositionValue> values = new HashMap<>();
    for (AborPositionRecord position : active.aborPositions())
      values.put(position.sourceRecord().identity().messageId().toString(),
          new UsdEffect.PositionValue(position.quantity(), position.price(), position.fxToUsd()));
    return values;
  }

  private UsdEffect.Result effect(ReconType type, BookBreak bookBreak, Map<String, MatchRecord> records,
      Map<String, UsdEffect.PositionValue> iborValues, Map<String, UsdEffect.PositionValue> aborValues,
      RunReferenceDataLoader.LoadedReferences refs, LocalDate date) {
    if (bookBreak.usdEffectStatus() != null)
      return new UsdEffect.Result(bookBreak.usdEffect(), bookBreak.usdEffectStatus());
    if (bookBreak.usdEffect() != null)
      return new UsdEffect.Result(bookBreak.usdEffect(), UsdEffectStatus.COMPUTED);
    if (type == ReconType.R4)
      return UsdEffect.calculateR4(bookBreak.core().reason(), bookBreak.core().internalIds(),
          bookBreak.core().externalIds(), iborValues, aborValues);
    return UsdEffect.calculate(type, bookBreak.core().reason(), bookBreak.core().internalIds(),
        bookBreak.core().externalIds(), records, refs.fxRate(date, bookBreak.core().ccy()));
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
  private void insertBreak(String runId, String fund, String type, LocalDate date, BookBreak row,
      UsdEffect.Result effect, Map<String, String> owners) {
    var core = row.core();
    Map<String, Object> details = new LinkedHashMap<>(row.details());
    details.put("kind", type + "." + core.reason().name());
    details.put("pass", core.pass().name());
    if (core.explained() != null) details.put("explained", core.explained());
    BigDecimal materiality = effect.status() == UsdEffectStatus.COMPUTED ? effect.usdEffect().abs() : null;
    String owner = owners.getOrDefault(core.reason().name(), owners.getOrDefault("default", "Trade Support"));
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
        .param("component", row.component()).param("owner", owner).param("explaining", writeJson(row.explainingMessageIds()))
        .param("linked", writeJson(row.linkedBreakKeys())).update();
  }

  private String writeJson(Object value) {
    try { return json.writeValueAsString(value); }
    catch (Exception e) { throw new IllegalStateException("Could not encode book result", e); }
  }
}
