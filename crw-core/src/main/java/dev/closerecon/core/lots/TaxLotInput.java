package dev.closerecon.core.lots;

import dev.closerecon.core.model.AborPositionRecord;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.TradeRecord;
import java.time.LocalDate;
import java.util.List;

public record TaxLotInput(
        String fundId, LocalDate asOfDate, List<LotRecord> iborLots, List<LotRecord> aborLots,
        List<AborPositionRecord> aborPositions, List<TradeRecord> trades, ReliefPolicy policy) {
    public TaxLotInput {
        iborLots = List.copyOf(iborLots);
        aborLots = List.copyOf(aborLots);
        aborPositions = List.copyOf(aborPositions);
        trades = List.copyOf(trades);
    }
}
