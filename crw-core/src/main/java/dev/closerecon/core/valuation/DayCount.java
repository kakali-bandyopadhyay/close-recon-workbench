package dev.closerecon.core.valuation;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

public enum DayCount {
    THIRTY_360, ACT_360, ACT_365F;

    public static Optional<DayCount> parse(String name) {
        return switch (name) {
            case "30/360" -> Optional.of(THIRTY_360);
            case "ACT/360" -> Optional.of(ACT_360);
            case "ACT/365F" -> Optional.of(ACT_365F);
            case null, default -> Optional.empty();
        };
    }

    public int days(LocalDate from, LocalDate to) {
        if (this != THIRTY_360) return Math.toIntExact(ChronoUnit.DAYS.between(from, to));
        // US 30/360 without the February month-end adjustment.
        int start = Math.min(30, from.getDayOfMonth());
        int end = start == 30 ? Math.min(30, to.getDayOfMonth()) : to.getDayOfMonth();
        return 360 * (to.getYear() - from.getYear())
                + 30 * (to.getMonthValue() - from.getMonthValue()) + end - start;
    }

    public BigDecimal fraction(LocalDate from, LocalDate to) {
        return BigDecimal.valueOf(days(from, to))
                .divide(BigDecimal.valueOf(this == ACT_365F ? 365 : 360), MathContext.DECIMAL128);
    }
}
