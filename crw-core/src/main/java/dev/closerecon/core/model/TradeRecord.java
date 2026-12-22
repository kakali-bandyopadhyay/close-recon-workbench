package dev.closerecon.core.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.Instant;

public record TradeRecord(
    FeedRecord sourceRecord,
    String tradeId,
    String blockId,
    String side,
    LocalDate tradeDate,
    LocalDate settlementDate,
    BigDecimal quantity,
    BigDecimal price,
    BigDecimal settlementCash,
    Instant tradeTime,
    String lotRef) {
    public TradeRecord(FeedRecord sourceRecord, String tradeId, String blockId, String side, LocalDate tradeDate,
                       LocalDate settlementDate, BigDecimal quantity, BigDecimal price, BigDecimal settlementCash) {
        this(sourceRecord, tradeId, blockId, side, tradeDate, settlementDate, quantity, price, settlementCash, null, null);
    }
}
