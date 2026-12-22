package dev.closerecon.core.model;

import java.math.BigDecimal;
import java.time.Instant;

public record AborPositionRecord(FeedRecord sourceRecord, BigDecimal quantity, BigDecimal bookCost, BigDecimal price,
                                 String priceSource, Instant priceTime, BigDecimal fxToUsd,
                                 BigDecimal accruedInterest, String dayCount) { }
