package dev.closerecon.service.runs;

import dev.closerecon.core.dq.DqRecord;
import dev.closerecon.core.model.CashBalanceRecord;
import dev.closerecon.core.model.CashMovementRecord;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.AborPositionRecord;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record ActiveSet(
        List<PositionRecord> positions,
        List<TradeRecord> trades,
        List<CashBalanceRecord> cashBalances,
        List<CashMovementRecord> cashMovements,
        List<LotRecord> iborLots,
        List<LotRecord> aborLots,
        List<IborValuationRecord> iborValuations,
        List<AborPositionRecord> aborPositions,
        List<DqRecord> dqRecords,
        List<UUID> excludedMessageIds,
        List<Map<String, Object>> blockingIssues) {
    public ActiveSet {
        positions = List.copyOf(positions);
        trades = List.copyOf(trades);
        cashBalances = List.copyOf(cashBalances);
        cashMovements = List.copyOf(cashMovements);
        iborLots = List.copyOf(iborLots);
        aborLots = List.copyOf(aborLots);
        iborValuations = List.copyOf(iborValuations);
        aborPositions = List.copyOf(aborPositions);
        dqRecords = List.copyOf(dqRecords);
        excludedMessageIds = List.copyOf(excludedMessageIds);
        blockingIssues = List.copyOf(blockingIssues);
    }
}
