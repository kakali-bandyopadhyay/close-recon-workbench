package dev.closerecon.core.calendar;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.io.InputStream;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.util.List;

public final class BusinessCalendar {
    private final List<LocalDate> holidays;

    public BusinessCalendar(List<LocalDate> holidays) { this.holidays = List.copyOf(holidays); }

    public static BusinessCalendar fromYaml(InputStream yaml) throws IOException {
        var mapper = new ObjectMapper(new YAMLFactory());
        var config = mapper.readValue(yaml, HolidayConfig.class);
        return new BusinessCalendar(config.holidays().stream().map(LocalDate::parse).toList());
    }

    public boolean isBusinessDay(LocalDate date) {
        return date.getDayOfWeek() != DayOfWeek.SATURDAY && date.getDayOfWeek() != DayOfWeek.SUNDAY && !holidays.contains(date);
    }
    public LocalDate nextBusinessDay(LocalDate date) { LocalDate d=date; do { d=d.plusDays(1); } while (!isBusinessDay(d)); return d; }
    public LocalDate previousBusinessDay(LocalDate date) { LocalDate d=date; do { d=d.minusDays(1); } while (!isBusinessDay(d)); return d; }
    /** Counts business dates in (startExclusive, endInclusive); negative when traversing backwards. */
    public long businessDaysBetween(LocalDate startExclusive, LocalDate endInclusive) {
        if (startExclusive.equals(endInclusive)) return 0;
        if (endInclusive.isBefore(startExclusive)) return -businessDaysBetween(endInclusive, startExclusive);
        long n=0; for (LocalDate d=startExclusive.plusDays(1); !d.isAfter(endInclusive); d=d.plusDays(1)) if (isBusinessDay(d)) n++;
        return n;
    }
    private record HolidayConfig(List<String> holidays) { }
}
