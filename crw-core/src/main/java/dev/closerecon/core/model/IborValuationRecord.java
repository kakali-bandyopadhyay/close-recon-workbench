package dev.closerecon.core.model;

import java.math.BigDecimal;
import java.time.Instant;

public record IborValuationRecord(FeedRecord sourceRecord, BigDecimal price, String priceSource, Instant priceTime,
                                  BigDecimal fxToUsd, BigDecimal accruedInterest, String dayCount) { }
