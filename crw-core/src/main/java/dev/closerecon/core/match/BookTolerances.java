package dev.closerecon.core.match;

import java.math.BigDecimal;
import java.util.List;

public record BookTolerances(
        BigDecimal fxBasisPoints, BigDecimal accrualAbsolute,
        BigDecimal bookCostAbsolute, BigDecimal bookCostRelative) {
    public BookTolerances {
        for (var value : List.of(fxBasisPoints, accrualAbsolute, bookCostAbsolute, bookCostRelative))
            if (value.signum() < 0) throw new IllegalArgumentException("Negative book tolerance");
    }
}
