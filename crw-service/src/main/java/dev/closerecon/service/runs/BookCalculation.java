package dev.closerecon.service.runs;

import dev.closerecon.core.dq.BookChecks;
import dev.closerecon.core.dq.DqResult;
import dev.closerecon.core.lots.ReliefMethod;
import dev.closerecon.core.lots.ReliefPolicy;
import dev.closerecon.core.lots.ReliefWarning;
import dev.closerecon.core.lots.TaxLotInput;
import dev.closerecon.core.lots.TaxLotReconciler;
import dev.closerecon.core.match.BookBreak;
import dev.closerecon.core.match.Match;
import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.match.SecurityXref;
import dev.closerecon.core.match.Side;
import dev.closerecon.core.model.AborPositionRecord;
import dev.closerecon.core.model.DqSeverity;
import dev.closerecon.core.model.FeedRecord;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.UsdEffectStatus;
import dev.closerecon.core.valuation.PositionValuationInput;
import dev.closerecon.core.valuation.PositionValuationReconciler;
import dev.closerecon.core.valuation.ValuationBridge;
import dev.closerecon.service.ingest.IngestConfiguration.FundSources;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Result of one position-valuation or tax-lot run, calculated without a database. */
record BookCalculation(
    List<Match> matches, List<ValuedBreak> breaks, List<ValuationBridge> bridges, List<DqResult> checks,
    List<ReliefWarning> warnings) {

  record ValuedBreak(BookBreak row, UsdEffect.Result effect, String owner) {}

  /** The previous business day's records are used only to find prices that were not refreshed. */
  static BookCalculation calculate(ReconType type, String fund, LocalDate date, ActiveSet active,
      ActiveSet previous, RunReferenceDataLoader.LoadedReferences refs) {
    var fundSources = refs.expectedSources().fund(fund);
    if (fundSources == null) throw new IllegalStateException("Expected-sources snapshot has no fund " + fund);
    List<DqResult> checks = new ArrayList<>();
    List<LotRecord> resolvedAborLots = active.aborLots().stream()
        .map(lot -> withSecurity(lot, refs.matchContext().xref().resolve("ABOR", lot.sourceRecord().securityId()).orElse(null)))
        .toList();
    List<AborPositionRecord> resolvedAborPositions = active.aborPositions().stream()
        .map(position -> withSecurity(position, refs.matchContext().xref().resolve("ABOR", position.sourceRecord().securityId()).orElse(null)))
        .toList();
    checks.addAll(BookChecks.lotOpenInvariant("IBOR", active.iborLots(), date));
    checks.addAll(BookChecks.lotSequenceInvalid("IBOR", active.iborLots()));
    checks.addAll(BookChecks.lotOpenInvariant("ABOR", resolvedAborLots, date));
    checks.addAll(BookChecks.lotSequenceInvalid("ABOR", resolvedAborLots));
    checks.addAll(BookChecks.lotReliefSum(active.iborLots(), active.trades()));
    if (type == ReconType.R4) {
      checks.addAll(BookChecks.lotPositionIntegrity("IBOR", active.iborLots(), active.positions()));
      checks.addAll(BookChecks.aborLotPositionIntegrity(resolvedAborLots, resolvedAborPositions));
      checks.addAll(BookChecks.iborValuationOrphan(active.iborValuations(), active.positions()));
      checks.addAll(BookChecks.missingSecurityTerms(active.iborValuations(), refs.bondSecurities(), refs.securityTerms().keySet()));
      checks.addAll(BookChecks.missingSecurityTermsForAbor(resolvedAborPositions, refs.bondSecurities(), refs.securityTerms().keySet()));
    } else {
      checks.addAll(BookChecks.aborLotPositionIntegrity(resolvedAborLots, resolvedAborPositions));
    }

    Set<String> excluded = new HashSet<>();
    List<ValuationBridge> bridges = List.of();
    List<ReliefWarning> warnings = List.of();
    List<BookBreak> breaks;
    List<Match> matches;
    if (type == ReconType.R4) {
      List<String> duplicate = BookChecks.r4DuplicateKeys(
          active.positions(), active.iborValuations(), resolvedAborPositions);
      excluded.addAll(duplicate);
      if (!duplicate.isEmpty()) checks.add(new DqResult("R4_KEY_DUPLICATE",
          DqSeverity.BLOCKING, duplicate.size(), duplicate.stream().limit(10).toList(),
          Map.of("excludedKeys", duplicate)));
      checks.addAll(stalePrices(active, previous, refs));
      ActiveSet filtered = filterR4(active, excluded, refs.matchContext().xref());
      var result = PositionValuationReconciler.reconcile(new PositionValuationInput(fund, date,
          filtered.positions(), filtered.iborValuations(), filtered.aborPositions(), filtered.trades(),
          date.atTime(fundSources.aborTradeCutoff()).toInstant(ZoneOffset.UTC), refs.securityTerms()),
          refs.matchContext());
      matches = result.matches();
      breaks = result.breaks();
      bridges = result.bridges();
    } else {
      List<String> duplicateIborLots = BookChecks.excludedR5DuplicateLotBuckets(active.iborLots());
      List<String> duplicateAborLots = BookChecks.excludedR5DuplicateLotBuckets(resolvedAborLots);
      List<String> duplicateAborPositions = BookChecks.duplicateAborPositionKeys(resolvedAborPositions);
      excluded.addAll(duplicateIborLots);
      excluded.addAll(duplicateAborLots);
      excluded.addAll(duplicateAborPositions);
      if (!duplicateAborPositions.isEmpty()) checks.add(new DqResult("R4_KEY_DUPLICATE",
          DqSeverity.BLOCKING, duplicateAborPositions.size(),
          duplicateAborPositions.stream().limit(10).toList(), Map.of("excludedKeys", duplicateAborPositions)));
      checks.addAll(stalePrices(active, previous, refs));
      ReliefPolicy policy = reliefPolicy(fundSources);
      var result = TaxLotReconciler.reconcile(new TaxLotInput(fund, date,
          filterLots(active.iborLots(), excluded), filterAborLots(active.aborLots(), excluded, refs.matchContext().xref()),
          filterAborPositions(active.aborPositions(), excluded, refs.matchContext().xref()),
          BookRunService.filterExcludedBucketSells(active.trades(), excluded), policy), refs.matchContext());
      matches = result.matches();
      breaks = result.breaks();
      warnings = result.warnings().stream().distinct().toList();
    }
    Map<String, MatchRecord> records = records(active, type);
    Map<String, UsdEffect.PositionValue> iborValues = type == ReconType.R4 ? iborValues(active) : Map.of();
    Map<String, UsdEffect.PositionValue> aborValues = type == ReconType.R4 ? aborValues(active) : Map.of();
    List<ValuedBreak> valued = breaks.stream().map(row -> new ValuedBreak(row,
        effect(type, row, records, iborValues, aborValues, refs, date), owner(row, refs.owners()))).toList();
    return new BookCalculation(matches, valued, bridges, checks, warnings);
  }

  private static String owner(BookBreak row, Map<String, String> owners) {
    return owners.getOrDefault(row.core().reason().name(), owners.getOrDefault("default", "Trade Support"));
  }

  private static List<DqResult> stalePrices(ActiveSet current, ActiveSet previous,
      RunReferenceDataLoader.LoadedReferences refs) {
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

  private static ActiveSet filterR4(ActiveSet active, Set<String> excluded,
      SecurityXref xref) {
    return new ActiveSet(active.positions().stream().filter(row -> !excluded.contains(key(row.sourceRecord()))).toList(),
        active.trades(), active.cashBalances(), active.cashMovements(), active.iborLots(), active.aborLots(),
        active.iborValuations().stream().filter(row -> !excluded.contains(key(row.sourceRecord()))).toList(),
        active.aborPositions().stream().filter(row -> !excluded.contains(resolvedKey(row.sourceRecord(), xref))).toList(),
        active.dqRecords(), active.excludedMessageIds(), active.blockingIssues());
  }

  private static List<LotRecord> filterLots(List<LotRecord> rows, Set<String> excluded) {
    return rows.stream().filter(row -> !excluded.contains(key(row.sourceRecord()))).toList();
  }

  private static List<LotRecord> filterAborLots(List<LotRecord> rows, Set<String> excluded,
      SecurityXref xref) {
    return rows.stream().filter(row -> !excluded.contains(resolvedKey(row.sourceRecord(), xref))).toList();
  }

  private static List<AborPositionRecord> filterAborPositions(List<AborPositionRecord> rows, Set<String> excluded,
      SecurityXref xref) {
    return rows.stream().filter(row -> !excluded.contains(resolvedKey(row.sourceRecord(), xref))).toList();
  }

  private static String key(FeedRecord record) {
    return record.accountId() + "|" + record.securityId() + "|" + record.currency();
  }

  private static String resolvedKey(FeedRecord record, SecurityXref xref) {
    String security = xref.resolve("ABOR", record.securityId()).orElse(null);
    return record.accountId() + "|" + (security == null ? record.securityId() : security) + "|" + record.currency();
  }

  private static LotRecord withSecurity(LotRecord lot, String security) {
    return new LotRecord(withSecurity(lot.sourceRecord(), security), lot.lotId(), lot.openTradeDate(),
        lot.openTradeTime(), lot.openSeq(), lot.openQty(), lot.unitCost(), lot.remainingQty(),
        lot.relievedQtyToday(), lot.status());
  }

  private static AborPositionRecord withSecurity(AborPositionRecord position, String security) {
    return new AborPositionRecord(withSecurity(position.sourceRecord(), security), position.quantity(),
        position.bookCost(), position.price(), position.priceSource(), position.priceTime(),
        position.fxToUsd(), position.accruedInterest(), position.dayCount());
  }

  private static FeedRecord withSecurity(FeedRecord record, String security) {
    return new FeedRecord(record.identity(), record.source(), record.fundId(), record.asOfDate(),
        record.recordType(), record.accountId(), security == null ? record.securityId() : security,
        record.currency(), record.rawPayload(), record.batchId());
  }

  private static ReliefPolicy reliefPolicy(FundSources fund) {
    var config = fund.reliefMethods();
    Map<String, ReliefMethod> ibor = new HashMap<>(), abor = new HashMap<>();
    for (var override : config.overrides()) {
      if (override.ibor() != null) ibor.put(override.security(), override.ibor());
      if (override.abor() != null) abor.put(override.security(), override.abor());
    }
    return new ReliefPolicy(config.ibor(), config.abor(), ibor, abor);
  }

  private static Map<String, MatchRecord> records(ActiveSet active, ReconType type) {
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

  private static Map<String, UsdEffect.PositionValue> iborValues(ActiveSet active) {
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

  private static Map<String, UsdEffect.PositionValue> aborValues(ActiveSet active) {
    Map<String, UsdEffect.PositionValue> values = new HashMap<>();
    for (AborPositionRecord position : active.aborPositions())
      values.put(position.sourceRecord().identity().messageId().toString(),
          new UsdEffect.PositionValue(position.quantity(), position.price(), position.fxToUsd()));
    return values;
  }

  private static UsdEffect.Result effect(ReconType type, BookBreak bookBreak, Map<String, MatchRecord> records,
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
}
