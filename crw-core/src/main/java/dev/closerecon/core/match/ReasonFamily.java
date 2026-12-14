package dev.closerecon.core.match;

import dev.closerecon.core.model.ReasonCode;

public enum ReasonFamily {
    MISSING,
    DIFF,
    BALANCE,
    CCY,
    REFDATA,
    DUPLICATE,
    MANY_TO_ONE;

    public static ReasonFamily of(ReasonCode code) {
        return switch (code) {
            case MISSING_INTERNAL, MISSING_EXTERNAL -> MISSING;
            case QTY_DIFF, PRICE_DIFF, AMOUNT_DIFF, SETTLE_DATE_DIFF, VALUE_DATE_DIFF -> DIFF;
            case BALANCE_DIFF -> BALANCE;
            case CCY_MISMATCH -> CCY;
            case SECURITY_ID_UNMAPPED -> REFDATA;
            case DUPLICATE_EXTERNAL -> DUPLICATE;
            case MANY_TO_ONE_UNRESOLVED, MANY_TO_ONE_AMBIGUOUS -> MANY_TO_ONE;
        };
    }
}
