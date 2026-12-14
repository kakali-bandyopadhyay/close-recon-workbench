package dev.closerecon.core.ageing;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.RunStatus;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.*;
import java.time.*;
import java.util.*;

class EpisodeOracleTest {
    @ParameterizedTest
    @ValueSource(strings = {"2", "3", "4", "5"})
    void matchesFixtureSnapshot(String seqText) throws Exception {
        long seq = Long.parseLong(seqText);
        var runs = loadRuns().stream().filter(r -> r.runSeq() <= seq).toList();
        var projected = EpisodeProjector.project(runs, Map.of());
        LocalDate asOf =
                runs.stream().filter(r -> r.runSeq() == seq).findFirst().orElseThrow().asOfDate();
        var cal =
                dev.closerecon.core.calendar.BusinessCalendar.fromYaml(
                        Files.newInputStream(Path.of("../config/holidays.yml")));
        var actual = new TreeSet<String>();
        for (var e : projected) {
            String age =
                    e.status() == EpisodeStatus.OPEN
                            ? Long.toString(Ageing.age(e, asOf, cal).orElseThrow())
                            : "";
            String bucket =
                    e.status() == EpisodeStatus.OPEN
                            ? AgeBucket.of(Long.parseLong(age)).label()
                            : "";
            actual.add(
                    String.join(
                            ",",
                            e.breakKey(),
                            Integer.toString(e.episodeNo()),
                            e.firstSeen().toString(),
                            e.lastSeen().toString(),
                            e.resolvedOn() == null ? "" : e.resolvedOn().toString(),
                            e.status().name(),
                            age,
                            bucket));
        }
        var expected = new TreeSet<String>();
        for (String line :
                Files.readAllLines(
                        Path.of("../fixtures/k1_episode_expected.csv"),
                        java.nio.charset.StandardCharsets.UTF_8)) {
            String[] c = line.split(",", -1);
            if (c[0].equals(seqText))
                expected.add(String.join(",", c[1], c[2], c[3], c[4], c[5], c[6], c[7], c[8]));
        }
        assertThat(actual).as("after_run_seq=%s", seq).isEqualTo(expected);
    }

    static List<RunView> loadRuns() throws Exception {
        var rows =
                Files.readAllLines(
                        Path.of("../fixtures/k1_episode_runs.csv"),
                        java.nio.charset.StandardCharsets.UTF_8);
        var groups = new LinkedHashMap<String, List<String[]>>();
        for (int i = 1; i < rows.size(); i++) {
            String[] c = rows.get(i).split(",", -1);
            groups.computeIfAbsent(c[1], k -> new ArrayList<>()).add(c);
        }
        var out = new ArrayList<RunView>();
        for (var g : groups.values()) {
            var c = g.get(0);
            var keys = new TreeSet<String>();
            for (var row : g) if (!row[4].isBlank()) keys.add(row[4]);
            out.add(
                    new RunView(
                            c[1],
                            LocalDate.parse(c[0]),
                            Long.parseLong(c[2]),
                            RunStatus.valueOf(c[3]),
                            keys));
        }
        return out;
    }
}
