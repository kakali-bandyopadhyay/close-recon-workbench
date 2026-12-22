package dev.closerecon.core.match;

import dev.closerecon.core.model.*;

import java.math.BigDecimal;
import java.time.LocalDate;

public record MatchRecord(
        String recordId,
        Side side,
        String sourceId,
        String fundId,
        String accountId,
        String securityId,
        String ccy,
        String tradeSide,
        LocalDate tradeDate,
        LocalDate settleDate,
        LocalDate valueDate,
        BigDecimal quantity,
        BigDecimal price,
        BigDecimal amount,
        String movementType,
        String ref,
        String blockId,
        BigDecimal openingBalance,
        BigDecimal closingBalance) {
    public static MatchRecord of(LotRecord lot, Side side) {
        var f = lot.sourceRecord();
        return new MatchRecord(
                (side == Side.INT ? "I:" : "A:") + lot.lotId(), side, f.source().name(),
                f.fundId(), f.accountId(), f.securityId(), f.currency(), null,
                lot.openTradeDate(), null, null, lot.remainingQty(), lot.unitCost(),
                null, null, lot.lotId(), null, null, null);
    }

    public static MatchRecord of(AborPositionRecord position) {
        return of(new PositionRecord(position.sourceRecord(), position.quantity(), position.price()),
                Side.EXT);
    }

    public static MatchRecord of(PositionRecord p, Side side) {
        var f = p.sourceRecord();
        return base(
                f,
                side,
                null,
                null,
                null,
                null,
                p.quantity(),
                p.price(),
                null,
                null,
                null,
                null,
                null,
                null);
    }

    public static MatchRecord of(TradeRecord t, Side side) {
        var f = t.sourceRecord();
        return base(
                f,
                side,
                t.side(),
                t.tradeDate(),
                t.settlementDate(),
                null,
                t.quantity(),
                t.price(),
                t.settlementCash(),
                null,
                null,
                t.blockId(),
                null,
                null);
    }

    public static MatchRecord of(CashMovementRecord c, Side side) {
        var f = c.sourceRecord();
        return base(
                f,
                side,
                null,
                null,
                null,
                c.valueDate(),
                null,
                null,
                c.signedAmount(),
                c.movementType() == null ? null : c.movementType().name(),
                c.reference(),
                null,
                null,
                null);
    }

    public static MatchRecord of(CashBalanceRecord c, Side side) {
        var f = c.sourceRecord();
        return base(
                f,
                side,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                c.openingBalance(),
                c.closingBalance());
    }

    private static MatchRecord base(
            FeedRecord f,
            Side side,
            String tradeSide,
            LocalDate tradeDate,
            LocalDate settleDate,
            LocalDate valueDate,
            BigDecimal quantity,
            BigDecimal price,
            BigDecimal amount,
            String movementType,
            String ref,
            String blockId,
            BigDecimal opening,
            BigDecimal closing) {
        return new MatchRecord(
                f.identity().messageId().toString(),
                side,
                f.source().name(),
                f.fundId(),
                f.accountId(),
                f.securityId(),
                f.currency(),
                tradeSide,
                tradeDate,
                settleDate,
                valueDate,
                quantity,
                price,
                amount,
                movementType,
                ref,
                blockId,
                opening,
                closing);
    }
}
