package dev.closerecon.core.valuation;

import dev.closerecon.core.model.AborPositionRecord;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.TradeRecord;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

public record PositionValuationInput(
        String fundId, LocalDate asOfDate, List<PositionRecord> positions,
        List<IborValuationRecord> iborValuations, List<AborPositionRecord> aborPositions,
        List<TradeRecord> trades, Instant aborTradeCutoff, Map<String, SecurityTerms> securityTerms) {
    public PositionValuationInput {
        positions = List.copyOf(positions);
        iborValuations = List.copyOf(iborValuations);
        aborPositions = List.copyOf(aborPositions);
        trades = List.copyOf(trades);
        securityTerms = Map.copyOf(securityTerms);
    }
}
