package dev.closerecon.core.valuation;

import static java.math.MathContext.DECIMAL128;

import java.math.BigDecimal;
import java.time.LocalDate;

public final class AccruedInterest {
    private AccruedInterest() {}

    public static BigDecimal of(SecurityTerms terms, BigDecimal units, DayCount basis, LocalDate asOf) {
        return units.multiply(terms.notionalPerUnit(), DECIMAL128)
                .multiply(terms.coupon(), DECIMAL128)
                .multiply(basis.fraction(terms.lastCouponDate(), asOf), DECIMAL128);
    }
}
