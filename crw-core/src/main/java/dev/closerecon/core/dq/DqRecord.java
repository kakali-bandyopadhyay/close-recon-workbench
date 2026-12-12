package dev.closerecon.core.dq;

import dev.closerecon.core.model.MovementType;
import dev.closerecon.core.model.SourceId;
import java.math.BigDecimal;
import java.time.LocalDate;

/** Immutable input row for pure data-quality checks. */
public record DqRecord(
        String messageId,
        SourceId source,
        String fundId,
        LocalDate asOfDate,
        String recordType,
        String accountId,
        String securityId,
        String currency,
        BigDecimal quantity,
        BigDecimal price,
        BigDecimal openingBalance,
        BigDecimal closingBalance,
        String movementId,
        LocalDate valueDate,
        BigDecimal signedAmount,
        MovementType movementType,
        String reference,
        String tradeId,
        String blockId,
        String side,
        LocalDate tradeDate,
        LocalDate settlementDate,
        BigDecimal settlementCash,
        String businessJson) { }
