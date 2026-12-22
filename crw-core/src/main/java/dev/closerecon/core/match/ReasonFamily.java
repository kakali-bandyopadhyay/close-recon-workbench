package dev.closerecon.core.match;

import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;

public enum ReasonFamily {
    MISSING,
    DIFF,
    BALANCE,
    CCY,
    REFDATA,
    DUPLICATE,
    MANY_TO_ONE,
    QTY,
    PRICE,
    FX,
    ACCRUAL,
    VALUATION_INPUT,
    BOOK_COST,
    RELIEF_METHOD;

    public static ReasonFamily of(ReconType type, ReasonCode code) {
        if (type == ReconType.R4) {
            if (code == ReasonCode.QTY_DIFF) return QTY;
            if (code == ReasonCode.PRICE_DIFF) return PRICE;
        }
        return of(code);
    }

    public static ReasonFamily of(ReasonCode code) {
        return switch (code) {
            case MISSING_INTERNAL, MISSING_EXTERNAL -> MISSING;
            case QTY_DIFF, PRICE_DIFF, AMOUNT_DIFF, SETTLE_DATE_DIFF, VALUE_DATE_DIFF -> DIFF;
            case BALANCE_DIFF -> BALANCE;
            case CCY_MISMATCH -> CCY;
            case SECURITY_ID_UNMAPPED -> REFDATA;
            case DUPLICATE_EXTERNAL -> DUPLICATE;
            case MANY_TO_ONE_UNRESOLVED, MANY_TO_ONE_AMBIGUOUS -> MANY_TO_ONE;
            case TIMING_EXPLAINED -> QTY;
            case FX_RATE_DIFF -> FX;
            case ACCRUAL_DIFF -> ACCRUAL;
            case VALUATION_INPUT_INVALID -> VALUATION_INPUT;
            case BOOK_COST_DIFF -> BOOK_COST;
            case LOT_COST_DIFF -> DIFF;
            case LOT_RELIEF_METHOD_MISMATCH -> RELIEF_METHOD;
        };
    }
}
