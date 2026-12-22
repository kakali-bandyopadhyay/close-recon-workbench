package dev.closerecon.core.lots;

import dev.closerecon.core.model.LotRecord;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

public record ReliefLot(
        String lotId, LocalDate openTradeDate, Instant openTradeTime, long openSeq,
        BigDecimal unitCost, BigDecimal quantity) {
    public static ReliefLot of(LotRecord lot) {
        return new ReliefLot(lot.lotId(), lot.openTradeDate(), lot.openTradeTime(), lot.openSeq(),
                lot.unitCost(), lot.remainingQty().add(lot.relievedQtyToday()));
    }
}
