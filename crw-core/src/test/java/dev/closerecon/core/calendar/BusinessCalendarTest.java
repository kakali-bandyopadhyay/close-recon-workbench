package dev.closerecon.core.calendar;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class BusinessCalendarTest {
    private BusinessCalendar calendar() throws Exception {
        return BusinessCalendar.fromYaml(new ByteArrayInputStream("holidays:\n  - '2026-12-25'\n".getBytes(StandardCharsets.UTF_8)));
    }
    @Test void skipsWeekendAndSyntheticHolidayAcrossSimulatorWindow() throws Exception {
        var c=calendar();
        assertThat(c.isBusinessDay(LocalDate.parse("2026-12-25"))).isFalse();
        assertThat(c.nextBusinessDay(LocalDate.parse("2026-12-24"))).isEqualTo(LocalDate.parse("2026-12-28"));
        assertThat(c.previousBusinessDay(LocalDate.parse("2026-12-28"))).isEqualTo(LocalDate.parse("2026-12-24"));
        assertThat(c.businessDaysBetween(LocalDate.parse("2026-12-24"), LocalDate.parse("2026-12-29"))).isEqualTo(2);
    }
}
