package dev.closerecon.core.model;
import java.math.BigDecimal;
public record PositionRecord(FeedRecord sourceRecord, BigDecimal quantity, BigDecimal price) { }
