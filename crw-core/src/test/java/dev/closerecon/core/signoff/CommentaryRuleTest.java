package dev.closerecon.core.signoff;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.ReasonCode;

import org.junit.jupiter.api.Test;

import java.math.*;
import java.util.*;

class CommentaryRuleTest {
    static GuardBreak b(
            String key,
            ReasonCode reason,
            Boolean explained,
            UsdEffectStatus status,
            String usd,
            boolean overdue,
            boolean has) {
        return new GuardBreak(
                key,
                reason,
                explained,
                status,
                usd == null ? null : new BigDecimal(usd),
                overdue,
                has);
    }

    static List<String> missing(GuardBreak... b) {
        return CommentaryRule.missing(List.of(b), new BigDecimal("1000"));
    }

    @Test
    void thresholdIsStrictAndEffectUsesAbsoluteValue() {
        assertThat(
                        missing(
                                b(
                                        "at",
                                        ReasonCode.AMOUNT_DIFF,
                                        true,
                                        UsdEffectStatus.COMPUTED,
                                        "1000",
                                        false,
                                        false)))
                .isEmpty();
        assertThat(
                        missing(
                                b(
                                        "negative",
                                        ReasonCode.AMOUNT_DIFF,
                                        true,
                                        UsdEffectStatus.COMPUTED,
                                        "-1001",
                                        false,
                                        false)))
                .containsExactly("negative");
    }

    @Test
    void invalidAndNotApplicableEffectsRequireCommentary() {
        assertThat(
                        missing(
                                b(
                                        "i",
                                        ReasonCode.AMOUNT_DIFF,
                                        true,
                                        UsdEffectStatus.INPUT_INVALID,
                                        null,
                                        false,
                                        false),
                                b(
                                        "n",
                                        ReasonCode.AMOUNT_DIFF,
                                        true,
                                        UsdEffectStatus.NOT_APPLICABLE,
                                        null,
                                        false,
                                        false)))
                .containsExactly("i", "n");
    }

    @Test
    void unexplainedBalanceAndOverdueTimingRequireCommentary() {
        assertThat(
                        missing(
                                b(
                                        "false",
                                        ReasonCode.BALANCE_DIFF,
                                        false,
                                        UsdEffectStatus.COMPUTED,
                                        "0",
                                        false,
                                        false),
                                b(
                                        "true",
                                        ReasonCode.BALANCE_DIFF,
                                        true,
                                        UsdEffectStatus.COMPUTED,
                                        "0",
                                        false,
                                        false),
                                b(
                                        "late",
                                        ReasonCode.AMOUNT_DIFF,
                                        true,
                                        UsdEffectStatus.COMPUTED,
                                        "0",
                                        true,
                                        false)))
                .containsExactly("false", "late");
        assertThat(
                        missing(
                                b(
                                        "covered",
                                        ReasonCode.BALANCE_DIFF,
                                        false,
                                        UsdEffectStatus.COMPUTED,
                                        "0",
                                        false,
                                        true)))
                .isEmpty();
    }
}
