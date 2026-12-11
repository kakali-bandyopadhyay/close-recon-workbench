package dev.closerecon.core.model;
import java.math.BigDecimal;
import java.time.LocalDate;
public record CashMovementRecord(FeedRecord sourceRecord, String movementId, LocalDate valueDate, BigDecimal signedAmount, MovementType movementType, String reference) { }
