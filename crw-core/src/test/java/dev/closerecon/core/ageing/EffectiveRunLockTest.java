package dev.closerecon.core.ageing;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.RunStatus;

import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.*;

class EffectiveRunLockTest {
    @Test
    void lockSelectsLockedRunInsteadOfCorrection() {
        var d = LocalDate.of(2026, 12, 24);
        var runs =
                List.of(
                        new RunView("D1-a", d.minusDays(1), 1, RunStatus.COMPLETE, Set.of("K3")),
                        new RunView("D2-a", d, 2, RunStatus.COMPLETE, Set.of()),
                        new RunView("D2-b", d, 3, RunStatus.COMPLETE, Set.of("K3")));
        var a = EpisodeProjector.project(runs, Map.of(d, "D2-a"));
        assertThat(a)
                .contains(
                        new Episode(
                                "K3",
                                1,
                                d.minusDays(1),
                                d.minusDays(1),
                                d,
                                EpisodeStatus.RESOLVED));
        var b = EpisodeProjector.project(runs, Map.of(d, "D2-b"));
        assertThat(b).contains(new Episode("K3", 1, d.minusDays(1), d, null, EpisodeStatus.OPEN));
    }
}
