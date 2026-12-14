package dev.closerecon.core.ageing;

import dev.closerecon.core.calendar.BusinessCalendar;

import java.time.LocalDate;
import java.util.OptionalLong;

public final class Ageing {
    private Ageing() {}

    public static OptionalLong age(Episode e, LocalDate asOf, BusinessCalendar cal) {
        if (e.status() == EpisodeStatus.RESOLVED) return OptionalLong.empty();
        if (asOf.isBefore(e.firstSeen()))
            throw new IllegalArgumentException("asOf is earlier than firstSeen");
        return OptionalLong.of(cal.businessDaysBetween(e.firstSeen(), asOf));
    }
}
