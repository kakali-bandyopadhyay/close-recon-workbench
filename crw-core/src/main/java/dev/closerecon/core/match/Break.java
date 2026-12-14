package dev.closerecon.core.match;

import dev.closerecon.core.model.ReasonCode;

import java.math.BigDecimal;
import java.util.List;

public record Break(
        PassLabel pass,
        ReasonCode reason,
        List<ReasonCode> secondary,
        Boolean explained,
        List<String> internalIds,
        List<String> externalIds,
        BigDecimal signedDiff,
        String accountId,
        String securityOrRef,
        String breakKey,
        String ccy) {
    public Break {
        secondary = List.copyOf(secondary);
        internalIds = internalIds.stream().sorted().toList();
        externalIds = externalIds.stream().sorted().toList();
    }
}
