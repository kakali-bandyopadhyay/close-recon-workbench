package dev.closerecon.core.signoff;

import java.math.BigDecimal;
import java.util.List;

public final class CommentaryRule {
    private CommentaryRule() {}

    public static List<String> missing(List<GuardBreak> breaks, BigDecimal thresholdUsd) {
        return breaks.stream()
                .filter(b -> needs(b, thresholdUsd) && !b.hasCommentary())
                .map(GuardBreak::breakKey)
                .distinct()
                .sorted()
                .toList();
    }

    private static boolean needs(GuardBreak b, BigDecimal threshold) {
        if (b.usdEffectStatus() == UsdEffectStatus.INPUT_INVALID
                || b.usdEffectStatus() == UsdEffectStatus.NOT_APPLICABLE) return true;
        if (b.usdEffectStatus() == UsdEffectStatus.COMPUTED
                && b.usdEffect() != null
                && b.usdEffect().abs().compareTo(threshold) > 0) return true;
        return (b.reason() == dev.closerecon.core.model.ReasonCode.BALANCE_DIFF
                        && Boolean.FALSE.equals(b.explained()))
                || b.overdueTiming();
    }
}
