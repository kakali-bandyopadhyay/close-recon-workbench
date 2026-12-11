package dev.closerecon.core.model;
import java.math.BigDecimal;
public record CashBalanceRecord(FeedRecord sourceRecord, BigDecimal openingBalance, BigDecimal closingBalance) { }
