package dev.closerecon.core.lots;

import java.math.BigDecimal;

public record Allocation(String messageId, String lotId, BigDecimal quantity) {}
