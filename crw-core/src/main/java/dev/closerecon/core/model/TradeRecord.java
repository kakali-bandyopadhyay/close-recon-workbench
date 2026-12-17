package dev.closerecon.core.model;

import java.math.BigDecimal;
import java.time.LocalDate;

public record TradeRecord(
    FeedRecord sourceRecord,
    String tradeId,
    String blockId,
    String side,
    LocalDate tradeDate,
    LocalDate settlementDate,
    BigDecimal quantity,
    BigDecimal price,
    BigDecimal settlementCash) {}
