package dev.closerecon.core;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.match.*;
import dev.closerecon.core.model.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.stream.Collectors;

public final class BookFixtures {
    private BookFixtures() {}

    public static final String FUND = "EQUITY_LS";
    public static final LocalDate DATE = LocalDate.parse("2026-12-23");

    public static MatchContext context() throws IOException {
        return new MatchContext(
                MatchRules.fromYaml(Files.newInputStream(Path.of("../config/match-rules.yml"))),
                SecurityXref.fromCsv(Files.newInputStream(Path.of("../fixtures/k3_security_xref.csv"))),
                BusinessCalendar.fromYaml(Files.newInputStream(Path.of("../config/holidays.yml"))));
    }

    public static List<String[]> rows(String file) throws IOException {
        return Files.readAllLines(Path.of("../fixtures/k3_" + file + ".csv")).stream().skip(1)
                .map(line -> {
                    if (!file.equals("r4_expected")) return line.split(",", -1);
                    var fields = line.split(",", 9);
                    if (fields[8].startsWith("\""))
                        fields[8] = fields[8].substring(1, fields[8].length() - 1);
                    return fields;
                }).toList();
    }

    public static BigDecimal decimal(String s) { return s.isEmpty() ? null : new BigDecimal(s); }
    public static Instant instant(String s) { return s.isEmpty() ? null : Instant.parse(s); }
    public static String optional(String s) { return s.isEmpty() ? null : s; }

    public static String money(BigDecimal value) {
        return value == null ? "" : value.setScale(2, RoundingMode.HALF_EVEN).toPlainString();
    }

    public static String details(BookBreak b) {
        return b.details().entrySet().stream().map(e -> {
            Object value = e.getValue();
            if (e.getKey().equals("ai_ibor_recomputed") && value instanceof BigDecimal amount)
                value = amount.setScale(2, RoundingMode.HALF_EVEN);
            return e.getKey() + "=" + display(value);
        })
                .collect(Collectors.joining(";"));
    }

    private static String display(Object value) {
        if (value instanceof BigDecimal d) return d.stripTrailingZeros().toPlainString();
        if (value instanceof List<?> list)
            return list.stream().map(item -> {
                var input = (Map<?, ?>) item;
                return input.get("book") + "." + input.get("field") + "=" + display(input.get("value"));
            }).collect(Collectors.joining(","));
        return String.valueOf(value);
    }

    public static UUID uuid(String label) {
        return label.length() == 36 ? UUID.fromString(label)
                : UUID.nameUUIDFromBytes(label.getBytes(StandardCharsets.UTF_8));
    }

    public static FeedRecord feed(String label, SourceId source, String account,
                                  String security, String ccy, LocalDate date) {
        var identity = new MessageIdentity(uuid(label), null, CorrectionAction.ADD, "");
        return new FeedRecord(identity, source, FUND, date, "", account, security, ccy, "", null);
    }

    public static LotRecord lot(String[] r) {
        var source = r[2].equals("IBOR") ? SourceId.INT_IBOR : SourceId.ABOR;
        var feed = feed(r[2] + r[3], source, r[4], r[5], r[6], LocalDate.parse(r[1]));
        return new LotRecord(feed, r[3], LocalDate.parse(r[7]), instant(r[8]), Long.parseLong(r[9]),
                decimal(r[10]), decimal(r[11]), decimal(r[12]), decimal(r[13]), LotStatus.valueOf(r[14]));
    }

    public static TradeRecord trade(FeedRecord feed, String side, String qty, String time, String ref) {
        return new TradeRecord(feed, "", null, side, feed.asOfDate(), null,
                decimal(qty), null, null, instant(time), optional(ref));
    }
}
