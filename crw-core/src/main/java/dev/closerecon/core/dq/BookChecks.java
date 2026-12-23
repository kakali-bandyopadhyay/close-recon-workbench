package dev.closerecon.core.dq;

import dev.closerecon.core.model.DqSeverity;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.AborPositionRecord;
import java.time.Instant;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Pure data-quality checks for book positions and lots. */
public final class BookChecks {
    private BookChecks() { }

    public static List<DqResult> lotPositionIntegrity(String book, List<LotRecord> lots,
                                                       List<PositionRecord> positions) {
        Map<String, BigDecimal> lotQty = new HashMap<>();
        Map<String, BigDecimal> positionQty = new HashMap<>();
        for (LotRecord lot : lots) {
            String key = key(lot.sourceRecord().accountId(), lot.sourceRecord().securityId(), lot.sourceRecord().currency());
            if (lot.status() != null && lot.status().name().equals("OPEN"))
                lotQty.merge(key, value(lot.remainingQty()), BigDecimal::add);
        }
        for (PositionRecord position : positions) {
            String key = key(position.sourceRecord().accountId(), position.sourceRecord().securityId(), position.sourceRecord().currency());
            positionQty.merge(key, value(position.quantity()), BigDecimal::add);
        }
        Set<String> keys = new HashSet<>(lotQty.keySet());
        keys.addAll(positionQty.keySet());
        List<String> mismatches = new ArrayList<>();
        for (String key : keys) {
            if (lotQty.getOrDefault(key, BigDecimal.ZERO).compareTo(positionQty.getOrDefault(key, BigDecimal.ZERO)) != 0)
                mismatches.add(key);
        }
        if (mismatches.isEmpty()) return List.of();
        return List.of(new DqResult("LOT_POSITION_INTEGRITY", DqSeverity.BLOCKING, mismatches.size(),
                mismatches.stream().limit(10).toList(), Map.of("book", book, "keys", mismatches)));
    }

    public static List<DqResult> aborLotPositionIntegrity(List<LotRecord> lots,
                                                           List<AborPositionRecord> positions) {
        Map<String, BigDecimal> lotQty = new HashMap<>();
        Map<String, BigDecimal> positionQty = new HashMap<>();
        for (LotRecord lot : lots) {
            String key = key(lot.sourceRecord().accountId(), lot.sourceRecord().securityId(), lot.sourceRecord().currency());
            if (lot.status() != null && lot.status().name().equals("OPEN"))
                lotQty.merge(key, value(lot.remainingQty()), BigDecimal::add);
        }
        for (AborPositionRecord position : positions) {
            String key = key(position.sourceRecord().accountId(), position.sourceRecord().securityId(), position.sourceRecord().currency());
            positionQty.merge(key, value(position.quantity()), BigDecimal::add);
        }
        Set<String> keys = new HashSet<>(lotQty.keySet());
        keys.addAll(positionQty.keySet());
        List<String> mismatch = keys.stream().filter(k -> lotQty.getOrDefault(k, BigDecimal.ZERO)
                .compareTo(positionQty.getOrDefault(k, BigDecimal.ZERO)) != 0).toList();
        if (mismatch.isEmpty()) return List.of();
        return List.of(new DqResult("LOT_POSITION_INTEGRITY", DqSeverity.BLOCKING, mismatch.size(),
                mismatch.stream().limit(10).toList(), Map.of("book", "ABOR")));
    }

    public static List<DqResult> lotOpenInvariant(String book, List<LotRecord> lots, LocalDate asOf) {
        List<String> invalid = new ArrayList<>();
        for (LotRecord lot : lots) {
            boolean bad = lot.openQty() == null || lot.remainingQty() == null || lot.unitCost() == null
                    || lot.relievedQtyToday() == null || lot.openTradeDate() == null
                    || lot.remainingQty().compareTo(lot.openQty()) > 0
                    || lot.relievedQtyToday().signum() < 0 || lot.unitCost().signum() <= 0
                    || lot.openTradeDate().isAfter(asOf);
            if (bad) invalid.add(lot.lotId());
        }
        if (invalid.isEmpty()) return List.of();
        return List.of(new DqResult("LOT_OPEN_INVARIANT", DqSeverity.BLOCKING, invalid.size(),
                invalid.stream().limit(10).toList(), Map.of("book", book)));
    }

    public static List<DqResult> lotSequenceInvalid(String book, List<LotRecord> lots) {
        List<String> invalid = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        Map<String, List<LotRecord>> buckets = new HashMap<>();
        for (LotRecord lot : lots) {
            String key = key(lot.sourceRecord().accountId(), lot.sourceRecord().securityId());
            if (!ids.add(lot.lotId())) invalid.add(lot.lotId());
            buckets.computeIfAbsent(key, ignored -> new ArrayList<>()).add(lot);
        }
        for (List<LotRecord> bucket : buckets.values()) {
            Set<Long> sequences = new HashSet<>();
            for (LotRecord lot : bucket) if (!sequences.add(lot.openSeq())) invalid.add(lot.lotId());
            List<LotRecord> ordered = bucket.stream()
                    .sorted(java.util.Comparator.comparingLong(LotRecord::openSeq)).toList();
            for (int i = 0; i < ordered.size(); i++) {
                LotRecord before = ordered.get(i);
                for (int j = i + 1; j < ordered.size(); j++) {
                    LotRecord after = ordered.get(j);
                    int dateOrder = before.openTradeDate().compareTo(after.openTradeDate());
                    boolean timeReversed = dateOrder == 0 && before.openTradeTime() != null
                            && after.openTradeTime() != null
                            && before.openTradeTime().isAfter(after.openTradeTime());
                    if (dateOrder > 0 || timeReversed) invalid.add(after.lotId());
                }
            }
        }
        if (invalid.isEmpty()) return List.of();
        return List.of(new DqResult("LOT_SEQ_INVALID", DqSeverity.BLOCKING, invalid.size(),
                invalid.stream().distinct().limit(10).toList(), Map.of("book", book)));
    }

    public static List<String> excludedR5DuplicateLotBuckets(List<LotRecord> lots) {
        Map<String, Integer> idCounts = new HashMap<>();
        for (LotRecord lot : lots) idCounts.merge(lot.lotId(), 1, Integer::sum);
        return lots.stream()
                .filter(lot -> idCounts.getOrDefault(lot.lotId(), 0) > 1)
                .map(lot -> key(lot.sourceRecord().accountId(), lot.sourceRecord().securityId(),
                        lot.sourceRecord().currency()))
                .distinct().sorted().toList();
    }

    public static List<DqResult> lotReliefSum(List<LotRecord> lots, List<TradeRecord> sells) {
        Map<String, BigDecimal> relieved = new HashMap<>();
        Map<String, BigDecimal> sold = new HashMap<>();
        for (LotRecord lot : lots) relieved.merge(key(lot.sourceRecord().accountId(), lot.sourceRecord().securityId()),
                value(lot.relievedQtyToday()), BigDecimal::add);
        for (TradeRecord trade : sells) if ("SELL".equals(trade.side()))
            sold.merge(key(trade.sourceRecord().accountId(), trade.sourceRecord().securityId()),
                    value(trade.quantity()), BigDecimal::add);
        Set<String> keys = new HashSet<>(relieved.keySet());
        keys.addAll(sold.keySet());
        List<String> mismatch = keys.stream().filter(k -> relieved.getOrDefault(k, BigDecimal.ZERO)
                .compareTo(sold.getOrDefault(k, BigDecimal.ZERO)) != 0).toList();
        if (mismatch.isEmpty()) return List.of();
        return List.of(new DqResult("LOT_RELIEF_SUM", DqSeverity.WARNING, mismatch.size(),
                mismatch.stream().limit(10).toList(), Map.of()));
    }

    public static List<DqResult> iborValuationOrphan(List<IborValuationRecord> valuations,
                                                     List<PositionRecord> positions) {
        Set<String> keys = new HashSet<>();
        positions.forEach(p -> keys.add(key(p.sourceRecord().accountId(), p.sourceRecord().securityId(), p.sourceRecord().currency())));
        List<String> orphan = valuations.stream().map(v -> key(v.sourceRecord().accountId(), v.sourceRecord().securityId(), v.sourceRecord().currency()))
                .filter(k -> !keys.contains(k)).toList();
        if (orphan.isEmpty()) return List.of();
        return List.of(new DqResult("IBOR_VALUATION_ORPHAN", DqSeverity.WARNING, orphan.size(),
                orphan.stream().limit(10).toList(), Map.of()));
    }

    public static List<String> duplicateIborValuationKeys(List<IborValuationRecord> valuations) {
        return duplicateKeys(valuations.stream().map(v -> key(v.sourceRecord().accountId(),
                v.sourceRecord().securityId(), v.sourceRecord().currency())).toList());
    }

    public static List<String> duplicatePositionKeys(List<PositionRecord> positions) {
        return duplicateKeys(positions.stream().map(v -> key(v.sourceRecord().accountId(),
                v.sourceRecord().securityId(), v.sourceRecord().currency())).toList());
    }

    public static List<String> r4DuplicateKeys(List<PositionRecord> positions,
                                               List<IborValuationRecord> valuations,
                                               List<AborPositionRecord> aborPositions) {
        Set<String> duplicates = new HashSet<>(duplicatePositionKeys(positions));
        duplicates.addAll(duplicateIborValuationKeys(valuations));
        duplicates.addAll(duplicateAborPositionKeys(aborPositions));
        return duplicates.stream().sorted().toList();
    }

    public static List<String> duplicateAborPositionKeys(List<AborPositionRecord> positions) {
        return duplicateKeys(positions.stream().map(v -> key(v.sourceRecord().accountId(),
                v.sourceRecord().securityId(), v.sourceRecord().currency())).toList());
    }

    public static List<DqResult> r4KeyDuplicate(List<PositionRecord> positions,
                                                List<IborValuationRecord> valuations,
                                                List<AborPositionRecord> aborPositions) {
        List<String> keys = r4DuplicateKeys(positions, valuations, aborPositions);
        if (keys.isEmpty()) return List.of();
        return List.of(new DqResult("R4_KEY_DUPLICATE", DqSeverity.BLOCKING, keys.size(),
                keys.stream().limit(10).toList(), Map.of("excludedKeys", keys)));
    }

    public static List<DqResult> stalePrice(String book, Map<String, PriceObservation> current,
                                            Map<String, PriceObservation> previousBusinessDay) {
        List<String> stale = current.keySet().stream().filter(previousBusinessDay::containsKey)
                .filter(key -> current.get(key).price() != null && previousBusinessDay.get(key).price() != null)
                .filter(key -> current.get(key).priceTime() != null && previousBusinessDay.get(key).priceTime() != null)
                .filter(key -> current.get(key).price().compareTo(previousBusinessDay.get(key).price()) == 0
                        && current.get(key).priceTime().equals(previousBusinessDay.get(key).priceTime())).toList();
        if (stale.isEmpty()) return List.of();
        return List.of(new DqResult("STALE_PRICE", DqSeverity.WARNING, stale.size(), stale.stream().limit(10).toList(),
                Map.of("book", book)));
    }

    public record PriceObservation(BigDecimal price, Instant priceTime) { }

    public static List<DqResult> missingSecurityTerms(List<IborValuationRecord> valuations,
                                                       Set<String> bondSecurities, Set<String> terms) {
        List<String> missing = valuations.stream()
                .filter(v -> value(v.accruedInterest()).signum() != 0)
                .map(v -> v.sourceRecord().securityId())
                .filter(bondSecurities::contains)
                .filter(security -> !terms.contains(security)).distinct().toList();
        if (missing.isEmpty()) return List.of();
        return List.of(new DqResult("MISSING_SECURITY_TERMS", DqSeverity.BLOCKING, missing.size(),
                missing.stream().limit(10).toList(), Map.of()));
    }

    public static List<DqResult> missingSecurityTermsForAbor(List<AborPositionRecord> positions,
                                                              Set<String> bondSecurities, Set<String> terms) {
        List<String> missing = positions.stream()
                .filter(position -> value(position.accruedInterest()).signum() != 0)
                .map(position -> position.sourceRecord().securityId())
                .filter(bondSecurities::contains)
                .filter(security -> !terms.contains(security)).distinct().toList();
        if (missing.isEmpty()) return List.of();
        return List.of(new DqResult("MISSING_SECURITY_TERMS", DqSeverity.BLOCKING, missing.size(),
                missing.stream().limit(10).toList(), Map.of("book", "ABOR")));
    }

    private static String key(String account, String security) { return account + "|" + security; }
    private static String key(String account, String security, String currency) { return account + "|" + security + "|" + currency; }
    private static List<String> duplicateKeys(List<String> values) {
        Set<String> seen = new HashSet<>();
        return values.stream().filter(value -> !seen.add(value)).distinct().toList();
    }
    private static BigDecimal value(BigDecimal value) { return value == null ? BigDecimal.ZERO : value; }
}
