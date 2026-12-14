package dev.closerecon.core.ageing;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.RunStatus;

import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.*;

class EpisodePropertiesTest {
    private static final long SEED = 20261222L;

    @Test
    void projectionOrderBlockedRunsAndInvariantsAcrossSeededHistories() {
        var random = new Random(SEED);
        var start = LocalDate.of(2026, 12, 23);
        for (int trial = 0; trial < 200; trial++) {
            int dates = 1 + random.nextInt(12);
            var runs = new ArrayList<RunView>();
            long seq = 1;
            for (int d = 0; d < dates; d++) {
                var date = start.plusDays(d);
                int nr = 1 + random.nextInt(3);
                for (int j = 0; j < nr; j++) {
                    var keys = new TreeSet<String>();
                    for (int k = 1; k <= 6; k++) if (random.nextBoolean()) keys.add("k" + k);
                    var status =
                            random.nextInt(5) == 0
                                    ? RunStatus.BLOCKED_INCOMPLETE
                                    : RunStatus.COMPLETE;
                    runs.add(new RunView("r" + seq, date, seq++, status, keys));
                }
            }
            var base = EpisodeProjector.project(runs, Map.of());
            for (int n = 0; n < 50; n++) {
                var shuffled = new ArrayList<>(runs);
                Collections.shuffle(shuffled, random);
                assertThat(EpisodeProjector.project(shuffled, Map.of())).isEqualTo(base);
            }
            var withBlocked = new ArrayList<>(runs);
            withBlocked.add(
                    new RunView(
                            "blocked-extra",
                            start.plusDays(random.nextInt(dates)),
                            Long.MAX_VALUE,
                            RunStatus.BLOCKED_INCOMPLETE,
                            Set.of("alien")));
            assertThat(EpisodeProjector.project(withBlocked, Map.of())).isEqualTo(base);
            check(runs, base);
        }
    }

    private static void check(List<RunView> runs, List<Episode> es) {
        var counts = new TreeMap<String, List<Episode>>();
        es.forEach(e -> counts.computeIfAbsent(e.breakKey(), x -> new ArrayList<>()).add(e));
        var eff = EffectiveRuns.select(runs, Map.of());
        for (var list : counts.values()) {
            list.sort(Comparator.comparingInt(Episode::episodeNo));
            for (int i = 0; i < list.size(); i++) {
                var e = list.get(i);
                assertThat(e.episodeNo()).isEqualTo(i + 1);
                if (e.status() == EpisodeStatus.OPEN) assertThat(i).isEqualTo(list.size() - 1);
                if (e.resolvedOn() != null) assertThat(e.resolvedOn()).isAfter(e.lastSeen());
                if (i > 0)
                    assertThat(list.get(i - 1).resolvedOn().compareTo(e.firstSeen()))
                            .isLessThanOrEqualTo(0);
            }
            for (var run : eff.values())
                if (run.breakKeys().contains(list.get(0).breakKey()))
                    assertThat(list.stream().filter(e -> e.contains(run.asOfDate())).count())
                            .isEqualTo(1);
        }
    }
}
