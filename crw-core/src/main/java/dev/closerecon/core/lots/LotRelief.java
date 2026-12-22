package dev.closerecon.core.lots;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;

public final class LotRelief {
    private LotRelief() {}

    private static final Comparator<ReliefLot> AGE = Comparator.comparing(ReliefLot::openTradeDate)
            .thenComparingLong(ReliefLot::openSeq).thenComparing(ReliefLot::lotId);
    private static final Comparator<ReliefLot> HIGHEST_COST =
            Comparator.comparing(ReliefLot::unitCost).reversed().thenComparing(AGE);
    private static final Comparator<ReliefSell> TRADE_ORDER = Comparator
            .comparing(ReliefSell::tradeTime, Comparator.nullsLast(Comparator.naturalOrder()))
            .thenComparing(s -> s.messageId().toLowerCase(Locale.ROOT));

    public static ReliefResult relieve(ReliefMethod method, LocalDate asOf,
                                       List<ReliefLot> lots, List<ReliefSell> sells) {
        var ordered = lots.stream().sorted(method == ReliefMethod.HIFO ? HIGHEST_COST : AGE).toList();
        var remaining = new TreeMap<String, BigDecimal>();
        var byId = new HashMap<String, ReliefLot>();
        for (var lot : ordered) {
            remaining.put(lot.lotId(), lot.quantity());
            byId.put(lot.lotId(), lot);
        }
        var allocations = new ArrayList<Allocation>();
        var warnings = new ArrayList<ReliefWarning>();
        var shortfall = new TreeMap<String, BigDecimal>();
        for (var sell : sells.stream().sorted(TRADE_ORDER).toList()) {
            var candidates = ordered;
            if (method == ReliefMethod.SPECIFIC_ID) {
                var lot = byId.get(sell.lotRef());
                if (lot == null)
                    warnings.add(new ReliefWarning(sell.messageId(), "SPECIFIC_ID_REF_UNKNOWN"));
                else if (!eligible(lot, sell, asOf))
                    warnings.add(new ReliefWarning(sell.messageId(), "SPECIFIC_ID_REF_INELIGIBLE"));
                candidates = lot == null ? List.of() : List.of(lot);
            }
            var left = sell.quantity();
            for (var lot : candidates) {
                if (left.signum() == 0) break;
                if (!eligible(lot, sell, asOf)) continue;
                var available = remaining.get(lot.lotId());
                var taken = left.min(available);
                if (taken.signum() <= 0) continue;
                allocations.add(new Allocation(sell.messageId(), lot.lotId(), taken));
                remaining.put(lot.lotId(), available.subtract(taken));
                left = left.subtract(taken);
            }
            if (left.signum() > 0) {
                shortfall.put(sell.messageId(), left);
                warnings.add(new ReliefWarning(sell.messageId(), "LOT_SHORTFALL"));
            }
        }
        return new ReliefResult(allocations, remaining, shortfall, warnings);
    }

    private static boolean eligible(ReliefLot lot, ReliefSell sell, LocalDate asOf) {
        return lot.openTradeDate().isBefore(asOf)
                || (lot.openTradeDate().equals(asOf) && lot.openTradeTime() != null
                && sell.tradeTime() != null && lot.openTradeTime().isBefore(sell.tradeTime()));
    }
}
