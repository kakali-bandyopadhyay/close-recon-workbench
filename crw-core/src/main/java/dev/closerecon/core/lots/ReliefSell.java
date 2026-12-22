package dev.closerecon.core.lots;

import java.math.BigDecimal;
import java.time.Instant;

public record ReliefSell(String messageId, Instant tradeTime, BigDecimal quantity, String lotRef) {}
