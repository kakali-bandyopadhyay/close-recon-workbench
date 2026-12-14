package dev.closerecon.core.match;

import java.math.BigDecimal;

public record ToleranceRules(
        BigDecimal quantityAbsolute,
        BigDecimal priceBasisPoints,
        BigDecimal amountAbsolute,
        BigDecimal amountRelative,
        int dateBusinessDays) {}
