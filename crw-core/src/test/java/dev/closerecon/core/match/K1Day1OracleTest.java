package dev.closerecon.core.match;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.api.Test;

import java.io.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;

class K1Day1OracleTest {
    static record Source(String caseId, MatchRecord record) {}

    private record Expected(String caseId, String line) {}

    @Test
    void allDay1RowsMatchTheOracle() throws Exception {
        var source = loadInput();
        var cases = new HashMap<String, String>();
        source.forEach(s -> cases.put(s.record.recordId(), s.caseId));
        var xref =
                SecurityXref.fromCsv(
                        Files.newInputStream(Path.of("../fixtures/security_xref.csv")));
        var rules = MatchRules.fromYaml(Files.newInputStream(Path.of("../config/match-rules.yml")));
        var calendar =
                BusinessCalendar.fromYaml(Files.newInputStream(Path.of("../config/holidays.yml")));
        var ctx = new MatchContext(rules, xref, calendar);
        var matcher = new Matcher();
        var results = new EnumMap<ReconType, MatchResult>(ReconType.class);
        for (var type : List.of(ReconType.R1, ReconType.R3, ReconType.R2B))
            results.put(type, matcher.match(input(type, source, List.of()), ctx));
        var r2b = results.get(ReconType.R2B).breaks();
        results.put(ReconType.R2A, matcher.match(input(ReconType.R2A, source, r2b), ctx));
        var actual = new ArrayList<String>();
        for (var ent : results.entrySet()) {
            for (var m : ent.getValue().matches()) {
                String c = caseFor(cases, m.internalIds(), m.externalIds());
                actual.add(
                        row(
                                c,
                                ent.getKey(),
                                "MATCH",
                                m.pass(),
                                null,
                                List.of(),
                                null,
                                m.internalIds(),
                                m.externalIds(),
                                m.score(),
                                m.warnings().contains("PRICE_WARNING") ? "PRICE_WARNING" : null,
                                null));
            }
            for (var b : ent.getValue().breaks()) {
                String c = caseFor(cases, b.internalIds(), b.externalIds());
                actual.add(
                        row(
                                c,
                                ent.getKey(),
                                "BREAK",
                                b.pass(),
                                b.reason(),
                                b.secondary(),
                                b.explained(),
                                b.internalIds(),
                                b.externalIds(),
                                null,
                                null,
                                b.signedDiff()));
            }
        }
        var expected =
                Files.readAllLines(
                                Path.of("../fixtures/k1_day1_expected.csv"), StandardCharsets.UTF_8)
                        .stream()
                        .skip(1)
                        .toList();
        assertThat(expected).hasSize(29);
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }

    static MatchInput input(ReconType type, List<Source> rows, List<Break> r2b) {
        var ins = new ArrayList<MatchRecord>();
        var exts = new ArrayList<MatchRecord>();
        for (var s : rows)
            if (typeOf(s).equals(type)) {
                (s.record.side() == Side.INT ? ins : exts).add(s.record);
            }
        return new MatchInput(type, "EQUITY_LS", LocalDate.of(2026, 12, 23), ins, exts, r2b);
    }

    static ReconType typeOf(Source s) {
        return sType.get(s.record.recordId());
    }

    private static final Map<String, ReconType> sType = new HashMap<>();

    static List<Source> loadInput() throws Exception {
        var lines =
                Files.readAllLines(
                        Path.of("../fixtures/k1_day1_input.csv"), StandardCharsets.UTF_8);
        var out = new ArrayList<Source>();
        for (var line : lines.stream().skip(1).toList()) {
            var c = line.split(",", -1);
            if (c.length != 21)
                throw new IllegalStateException("Expected 21 fields, got " + c.length);
            ReconType type = type(c[1]);
            Side side = Side.valueOf(c[2]);
            String id = c[4];
            sType.put(id, type);
            var r =
                    new MatchRecord(
                            id,
                            side,
                            c[3],
                            c[5],
                            c[6],
                            blank(c[7]),
                            c[8],
                            blank(c[9]),
                            date(c[10]),
                            date(c[11]),
                            date(c[12]),
                            dec(c[13]),
                            dec(c[14]),
                            dec(c[15]),
                            blank(c[16]),
                            blank(c[17]),
                            blank(c[18]),
                            dec(c[19]),
                            dec(c[20]));
            out.add(new Source(c[0], r));
        }
        return out;
    }

    private static ReconType type(String x) {
        return switch (x.toUpperCase(Locale.ROOT)) {
            case "R2A" -> ReconType.R2A;
            case "R2B" -> ReconType.R2B;
            default -> ReconType.valueOf(x);
        };
    }

    private static String blank(String s) {
        return s.isEmpty() ? null : s;
    }

    private static BigDecimal dec(String s) {
        return s.isEmpty() ? null : new BigDecimal(s);
    }

    private static LocalDate date(String s) {
        return s.isEmpty() ? null : LocalDate.parse(s);
    }

    private static String caseFor(Map<String, String> cases, List<String> i, List<String> e) {
        return java.util.stream.Stream.concat(i.stream(), e.stream())
                .map(cases::get)
                .filter(Objects::nonNull)
                .findFirst()
                .orElseThrow();
    }

    private static String row(
            String id,
            ReconType type,
            String outcome,
            PassLabel pass,
            ReasonCode reason,
            List<ReasonCode> secondary,
            Boolean explained,
            List<String> ints,
            List<String> exts,
            BigDecimal score,
            String warning,
            BigDecimal diff) {
        return String.join(
                ",",
                id,
                csvType(type),
                outcome,
                pass.csv(),
                reason == null ? "" : reason.name(),
                secondary.stream()
                        .map(Enum::name)
                        .collect(java.util.stream.Collectors.joining("|")),
                explained == null ? "" : explained ? "Y" : "N",
                String.join("|", ints),
                String.join("|", exts),
                score == null
                        ? ""
                        : score.setScale(6, java.math.RoundingMode.HALF_UP).toPlainString(),
                warning == null ? "" : warning,
                diff == null
                        ? ""
                        : diff.setScale(2, java.math.RoundingMode.HALF_UP).toPlainString());
    }

    private static String csvType(ReconType t) {
        return switch (t) {
            case R2A -> "R2a";
            case R2B -> "R2b";
            default -> t.name();
        };
    }
}
