package dev.closerecon.core.ageing;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReasonCode;

import java.time.LocalDate;

public final class OverdueTiming {
    private OverdueTiming() {}

    /** A historical close can precede resolution, so use the requested date directly. */
    public static boolean isOverdue(Episode e, ReasonCode firstDayReason,
                                    LocalDate asOf, BusinessCalendar cal) {
        if (asOf.isBefore(e.firstSeen()))
            throw new IllegalArgumentException("asOf is earlier than firstSeen");
        return firstDayReason == ReasonCode.TIMING_EXPLAINED
                && cal.businessDaysBetween(e.firstSeen(), asOf) > 1;
    }
}
