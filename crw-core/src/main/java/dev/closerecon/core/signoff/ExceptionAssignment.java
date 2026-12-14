package dev.closerecon.core.signoff;

import dev.closerecon.core.calendar.BusinessCalendar;

import java.time.LocalDate;
import java.util.*;

public final class ExceptionAssignment {
    private ExceptionAssignment() {}

    public static CloseKey assign(
            CloseKey origin, List<Close> closesOfSameFundAndType, BusinessCalendar cal) {
        var candidates =
                closesOfSameFundAndType.stream()
                        .filter(
                                c ->
                                        c.key().fundId().equals(origin.fundId())
                                                && c.key().type() == origin.type()
                                                && c.key().asOfDate().isAfter(origin.asOfDate())
                                                && !c.isLocked())
                        .sorted(Comparator.comparing(c -> c.key().asOfDate()))
                        .toList();
        if (!candidates.isEmpty()) return candidates.get(0).key();
        LocalDate max =
                closesOfSameFundAndType.stream()
                        .filter(
                                c ->
                                        c.key().fundId().equals(origin.fundId())
                                                && c.key().type() == origin.type())
                        .map(c -> c.key().asOfDate())
                        .max(LocalDate::compareTo)
                        .orElse(origin.asOfDate());
        return new CloseKey(
                origin.fundId(),
                origin.type(),
                cal.nextBusinessDay(max.isAfter(origin.asOfDate()) ? max : origin.asOfDate()));
    }
}
