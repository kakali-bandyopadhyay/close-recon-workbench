package dev.closerecon.core.dq;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.DqSeverity;
import dev.closerecon.core.model.MovementType;
import dev.closerecon.core.model.SourceId;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Data quality checks. This class has no persistence or framework dependencies. */
public final class DqChecks {
    private static final BigDecimal CENT = new BigDecimal("0.01");
    private DqChecks() { }

    public static List<DqResult> evaluate(String reconType, LocalDate date, List<DqRecord> current,
                                          List<DqRecord> previousBusinessDay, BusinessCalendar calendar) {
        List<DqResult> results = new ArrayList<>();
        results.add(duplicates(current));
        if ("R1".equals(reconType)) {
            results.add(stalePrice(current, previousBusinessDay));
            results.add(isin(current, r -> r.source() == SourceId.INT_POS));
            results.add(nonPositivePrice(current));
        }
        if ("R3".equals(reconType)) {
            results.add(isin(current, r -> r.source() == SourceId.INT_TRD));
            results.add(nonPositivePrice(current));
        }
        if ("R2A".equals(reconType)) {
            results.add(rollforward(current, date));
            results.add(openingPriorClose(current, previousBusinessDay));
        }
        if ("R2B".equals(reconType)) {
            results.add(rollforward(current, date));
            results.add(cashPosition(current, date));
        }
        return results.stream().filter(r -> r != null && r.count() > 0).toList();
    }

    private static DqResult duplicates(List<DqRecord> rows) {
        Map<String, List<DqRecord>> groups = rows.stream().collect(Collectors.groupingBy(
                r -> r.source() + "|" + r.recordType() + "|" + r.businessJson(), TreeMap::new, Collectors.toList()));
        List<DqRecord> found = groups.values().stream().filter(g -> g.size() > 1).flatMap(List::stream).toList();
        return result("DUPLICATE_RECORD", DqSeverity.WARNING, found, Map.of("duplicateGroups",
                groups.values().stream().filter(g -> g.size() > 1).count()));
    }

    private static DqResult rollforward(List<DqRecord> rows, LocalDate date) {
        Map<String, List<DqRecord>> groups = rows.stream().filter(r -> r.asOfDate().equals(date))
                .filter(r -> r.openingBalance() != null || r.signedAmount() != null)
                .collect(Collectors.groupingBy(r -> r.source() + "|" + r.accountId() + "|" + r.currency(), TreeMap::new, Collectors.toList()));
        List<DqRecord> found = new ArrayList<>();
        Map<String, String> differences = new LinkedHashMap<>();
        for (var entry : groups.entrySet()) {
            List<DqRecord> balances = entry.getValue().stream().filter(r -> r.openingBalance() != null && r.closingBalance() != null).toList();
            if (balances.isEmpty()) continue;
            BigDecimal movements = entry.getValue().stream().filter(r -> r.signedAmount() != null).map(DqRecord::signedAmount).reduce(BigDecimal.ZERO, BigDecimal::add);
            for (DqRecord balance : balances) {
                BigDecimal difference = balance.openingBalance().add(movements).subtract(balance.closingBalance()).abs();
                if (difference.compareTo(CENT) > 0) {
                    found.add(balance);
                    differences.put(entry.getKey(), difference.toPlainString());
                }
            }
        }
        return result("STATEMENT_ROLLFORWARD_BREAK", DqSeverity.BLOCKING, found, Map.of("absoluteDifferences", differences));
    }

    private static DqResult openingPriorClose(List<DqRecord> current, List<DqRecord> previous) {
        Map<String, BigDecimal> prior = new HashMap<>();
        for (DqRecord r : previous) if (r.closingBalance() != null) prior.put(balanceKey(r), r.closingBalance());
        List<DqRecord> found = current.stream().filter(r -> r.openingBalance() != null && prior.containsKey(balanceKey(r)))
                .filter(r -> r.openingBalance().compareTo(prior.get(balanceKey(r))) != 0).toList();
        return result("OPENING_NE_PRIOR_CLOSING", DqSeverity.WARNING, found, Map.of("rule", "same source/account/currency"));
    }

    private static DqResult stalePrice(List<DqRecord> current, List<DqRecord> previous) {
        Map<String, BigDecimal> prior = new HashMap<>();
        for (DqRecord r : previous) if (r.price() != null) prior.put(r.source() + "|" + r.securityId(), r.price());
        List<DqRecord> found = current.stream().filter(r -> r.source() == SourceId.INT_POS && r.price() != null)
                .filter(r -> prior.containsKey(r.source() + "|" + r.securityId()))
                .filter(r -> r.price().compareTo(prior.get(r.source() + "|" + r.securityId())) == 0).toList();
        return result("STALE_PRICE", DqSeverity.WARNING, found, Map.of("rule", "same source/security as previous business day"));
    }

    private static DqResult cashPosition(List<DqRecord> rows, LocalDate date) {
        Map<String, BigDecimal> trades = new TreeMap<>();
        Map<String, BigDecimal> cash = new TreeMap<>();
        Map<String, DqRecord> representatives = new TreeMap<>();
        for (DqRecord row : rows) {
            String key = row.accountId() + "|" + row.currency();
            if (row.source() == SourceId.INT_TRD && date.equals(row.settlementDate()) && row.settlementCash() != null) {
                trades.merge(key, row.settlementCash(), BigDecimal::add);
                representatives.putIfAbsent(key, row);
            }
            if (row.source() == SourceId.INT_CASH && row.movementType() == MovementType.TRADE_SETTLEMENT
                    && date.equals(row.valueDate()) && row.signedAmount() != null) {
                cash.merge(key, row.signedAmount(), BigDecimal::add);
                representatives.putIfAbsent(key, row);
            }
        }
        List<DqRecord> found = new ArrayList<>();
        Map<String, String> differences = new LinkedHashMap<>();
        for (String key : representatives.keySet()) {
            BigDecimal difference = trades.getOrDefault(key, BigDecimal.ZERO).subtract(cash.getOrDefault(key, BigDecimal.ZERO)).abs();
            if (difference.compareTo(CENT) > 0) {
                found.add(representatives.get(key));
                differences.put(key, difference.toPlainString());
            }
        }
        return result("CASH_POSITION_INCONSISTENT", DqSeverity.WARNING, found, Map.of("absoluteDifferences", differences));
    }

    private static DqResult isin(List<DqRecord> rows, Predicate<DqRecord> internal) {
        List<DqRecord> found = rows.stream().filter(internal).filter(r -> r.securityId() != null)
                .filter(r -> !validIsin(r.securityId())).toList();
        return result("ISIN_CHECK_DIGIT", DqSeverity.WARNING, found, Map.of("rule", "ISO 6166 Luhn check digit"));
    }

    public static boolean validIsin(String isin) {
        if (isin == null || !isin.matches("[A-Z]{2}[A-Z0-9]{9}[0-9]")) return false;
        StringBuilder digits = new StringBuilder();
        for (char c : isin.toCharArray()) {
            if (c >= '0' && c <= '9') digits.append(c);
            else digits.append(c - 'A' + 10);
        }
        int sum = 0;
        boolean doubleDigit = false;
        for (int i = digits.length() - 1; i >= 0; i--) {
            int value = digits.charAt(i) - '0';
            if (doubleDigit) {
                value *= 2;
                if (value > 9) value -= 9;
            }
            sum += value;
            doubleDigit = !doubleDigit;
        }
        return sum % 10 == 0;
    }

    private static DqResult nonPositivePrice(List<DqRecord> rows) {
        List<DqRecord> found = rows.stream().filter(r -> r.price() != null && r.price().signum() <= 0).toList();
        return result("NON_POSITIVE_PRICE", DqSeverity.WARNING, found, Map.of("rule", "price must be positive"));
    }

    private static String balanceKey(DqRecord r) {
        return r.source() + "|" + r.accountId() + "|" + r.currency();
    }

    private static DqResult result(String code, DqSeverity severity, List<DqRecord> rows, Map<String, Object> details) {
        List<String> sample = rows.stream().map(DqRecord::messageId).filter(id -> id != null).distinct().sorted().limit(10).toList();
        return new DqResult(code, severity, rows.size(), sample, details);
    }
}
