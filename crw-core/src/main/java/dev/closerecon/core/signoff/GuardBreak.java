package dev.closerecon.core.signoff;

import dev.closerecon.core.model.ReasonCode;

import java.math.BigDecimal;

public record GuardBreak(
        String breakKey,
        ReasonCode reason,
        Boolean explained,
        UsdEffectStatus usdEffectStatus,
        BigDecimal usdEffect,
        boolean overdueTiming,
        boolean hasCommentary) {}
