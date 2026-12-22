package dev.closerecon.core.ageing;

import static dev.closerecon.core.BookFixtures.*;
import static dev.closerecon.core.model.ReasonCode.*;
import static dev.closerecon.core.model.ReconType.R4;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.closerecon.core.match.BreakKeys;
import dev.closerecon.core.match.ReasonFamily;
import dev.closerecon.core.model.*;
import dev.closerecon.core.signoff.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.LocalDate;
import java.util.*;

class OverdueTimingOracleTest {
    @ParameterizedTest
    @ValueSource(strings = {"TM1", "TM2", "TM3"})
    void timingFollowsTheFirstReasonAcrossCloses(String id) throws IOException {
        var cal = context().calendar();
        var runs = new ArrayList<RunView>();
        var days = rows("timing").stream().filter(r -> r[0].equals(id)).toList();
        var first = ReasonCode.valueOf(days.getFirst()[2]);
        for (var r : days) {
            var date = LocalDate.parse(r[1]);
            var reason = r[2].isBlank() ? null : ReasonCode.valueOf(r[2]);
            var keys = reason == null ? Set.<String>of() : Set.of(BreakKeys.of(
                    R4, FUND, "ACC-" + id, "ZZ0000000016", ReasonFamily.of(R4, reason)));
            runs.add(new RunView(id + date, date, runs.size() + 1, RunStatus.COMPLETE, keys));
            var episodes = EpisodeProjector.project(runs, Map.of());
            assertThat(episodes).hasSize(1);
            var e = episodes.getFirst();
            assertThat(e.firstSeen()).isEqualTo(LocalDate.parse(r[4]));
            assertThat(e.status()).isEqualTo(reason == null ? EpisodeStatus.RESOLVED : EpisodeStatus.OPEN);
            assertThat(Ageing.age(e, date, cal)).isEqualTo(
                    r[5].isEmpty() ? OptionalLong.empty() : OptionalLong.of(Long.parseLong(r[5])));
            var overdue = OverdueTiming.isOverdue(e, first, date, cal);
            assertThat(overdue).isEqualTo(r[6].equals("Y"));
            var guards = reason == null ? List.<GuardBreak>of() : List.of(new GuardBreak(
                    e.breakKey(), reason, null, UsdEffectStatus.COMPUTED, decimal(r[3]), overdue, false));
            assertThat(CommentaryRule.missing(guards, decimal("10000")))
                    .isEqualTo(r[7].equals("Y") ? List.of(e.breakKey()) : List.of());
        }
    }

    @Test
    void historicalAgeIsAvailableAfterResolution() throws IOException {
        var cal = context().calendar();
        var first = DATE.plusDays(1);
        var e = new Episode("key", 1, first, DATE.plusDays(6), DATE.plusDays(7), EpisodeStatus.RESOLVED);
        assertThat(OverdueTiming.isOverdue(e, TIMING_EXPLAINED, e.lastSeen(), cal)).isTrue();
        assertThatThrownBy(() -> OverdueTiming.isOverdue(e, QTY_DIFF, DATE, cal))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
