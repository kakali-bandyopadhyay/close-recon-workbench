package dev.closerecon.core.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

public record LotRecord(FeedRecord sourceRecord, String lotId, LocalDate openTradeDate, Instant openTradeTime,
                        long openSeq, BigDecimal openQty, BigDecimal unitCost, BigDecimal remainingQty,
                        BigDecimal relievedQtyToday, LotStatus status) { }
