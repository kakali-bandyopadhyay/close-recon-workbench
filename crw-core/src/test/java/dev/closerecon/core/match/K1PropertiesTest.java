package dev.closerecon.core.match;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;

class K1PropertiesTest {
    private static final long SEED = 20261219L;

    private record Run(EnumMap<ReconType, MatchResult> results) {}

    private record Sample(MatchInput input, List<MatchRecord> records) {}

    private Run day1(List<K1Day1OracleTest.Source> src) throws Exception {
        var ctx =
                new MatchContext(
                        MatchRules.fromYaml(
                                Files.newInputStream(Path.of("../config/match-rules.yml"))),
                        SecurityXref.fromCsv(
                                Files.newInputStream(Path.of("../fixtures/security_xref.csv"))),
                        BusinessCalendar.fromYaml(
                                Files.newInputStream(Path.of("../config/holidays.yml"))));
        var matcher = new Matcher();
        var out = new EnumMap<ReconType, MatchResult>(ReconType.class);
        for (var t : List.of(ReconType.R1, ReconType.R3, ReconType.R2B))
            out.put(t, matcher.match(K1Day1OracleTest.input(t, src, List.of()), ctx));
        out.put(
                ReconType.R2A,
                matcher.match(
                        K1Day1OracleTest.input(ReconType.R2A, src, out.get(ReconType.R2B).breaks()),
                        ctx));
        return new Run(out);
    }

    @Test
    void conservationOnFixtureAndSeededRandomInputs() throws Exception {
        var data = K1Day1OracleTest.loadInput();
        assertSourceConserved(data, day1(data));
        var random = new Random(SEED);
        var context = randomContext();
        var types = List.of(ReconType.R1, ReconType.R2A, ReconType.R2B, ReconType.R3);
        for (int n = 0; n < 200; n++) {
            var sample = sample(types.get(n % types.size()), n, random);
            var matcher = new Matcher();
            var result = matcher.match(sample.input(), context);
            assertConserved(
                    sample.records(),
                    new Run(new EnumMap<>(Map.of(sample.input().type(), result))));
        }
    }

    @Test
    void shufflingDoesNotChangeResultsAndRepeatedRunsAreIdentical() throws Exception {
        var original = K1Day1OracleTest.loadInput();
        var expected = day1(original);
        var random = new Random(SEED);
        for (int n = 0; n < 50; n++) {
            var shuffled = new ArrayList<>(original);
            Collections.shuffle(shuffled, random);
            assertThat(day1(shuffled)).isEqualTo(expected);
        }
        assertThat(day1(original)).isEqualTo(day1(original));
        var context = randomContext();
        var types = List.of(ReconType.R1, ReconType.R2A, ReconType.R2B, ReconType.R3);
        for (int n = 0; n < 50; n++) {
            var sample = sample(types.get(n % types.size()), n, random);
            var expectedResult = new Matcher().match(sample.input(), context);
            var shuffledInternal = new ArrayList<>(sample.input().internal());
            var shuffledExternal = new ArrayList<>(sample.input().external());
            Collections.shuffle(shuffledInternal, random);
            Collections.shuffle(shuffledExternal, random);
            var shuffledInput =
                    new MatchInput(
                            sample.input().type(),
                            sample.input().fundId(),
                            sample.input().asOfDate(),
                            shuffledInternal,
                            shuffledExternal,
                            List.of());
            assertThat(new Matcher().match(shuffledInput, context)).isEqualTo(expectedResult);
            assertThat(new Matcher().match(sample.input(), context)).isEqualTo(expectedResult);
        }
    }

    @Test
    void everyP1AndP2MatchSatisfiesItsComparedFieldsAndTolerances() throws Exception {
        var run = day1(K1Day1OracleTest.loadInput());
        var data = K1Day1OracleTest.loadInput();
        var byId = new HashMap<String, MatchRecord>();
        data.forEach(s -> byId.put(s.record().recordId(), s.record()));
        var rules = MatchRules.fromYaml(Files.newInputStream(Path.of("../config/match-rules.yml")));
        var calendar =
                BusinessCalendar.fromYaml(Files.newInputStream(Path.of("../config/holidays.yml")));
        for (var ent : run.results.entrySet())
            for (var m : ent.getValue().matches())
                if (m.pass() == PassLabel.P1 || m.pass() == PassLabel.P2) {
                    var i = byId.get(m.internalIds().get(0));
                    var e = byId.get(m.externalIds().get(0));
                    var tol = rules.forType(ent.getKey());
                    if (m.pass() == PassLabel.P1) {
                        switch (ent.getKey()) {
                            case R1 -> assertThat(i.quantity().compareTo(e.quantity())).isZero();
                            case R3 -> {
                                assertThat(i.quantity().compareTo(e.quantity())).isZero();
                                assertThat(i.price().compareTo(e.price())).isZero();
                                assertThat(i.amount().compareTo(e.amount())).isZero();
                                assertThat(i.settleDate()).isEqualTo(e.settleDate());
                            }
                            case R2A ->
                                    assertThat(i.closingBalance().compareTo(e.closingBalance()))
                                            .isZero();
                            case R2B -> {
                                assertThat(i.amount().compareTo(e.amount())).isZero();
                                assertThat(i.valueDate()).isEqualTo(e.valueDate());
                                assertThat(i.movementType()).isEqualTo(e.movementType());
                            }
                        }
                    } else {
                        switch (ent.getKey()) {
                            case R1 ->
                                    assertThat(i.quantity().subtract(e.quantity()).abs())
                                            .isLessThanOrEqualTo(tol.quantityAbsolute());
                            case R2B ->
                                    assertThat(i.amount().subtract(e.amount()).abs())
                                            .isLessThanOrEqualTo(
                                                    tol.amountAbsolute()
                                                            .min(
                                                                    i.amount()
                                                                            .abs()
                                                                            .multiply(
                                                                                    tol
                                                                                            .amountRelative())));
                            case R3 -> {
                                assertThat(i.quantity().subtract(e.quantity()).abs())
                                        .isLessThanOrEqualTo(tol.quantityAbsolute());
                                assertThat(
                                                i.price()
                                                        .subtract(e.price())
                                                        .abs()
                                                        .multiply(new BigDecimal("10000"))
                                                        .divide(
                                                                i.price().abs(),
                                                                java.math.MathContext.DECIMAL128))
                                        .isLessThanOrEqualTo(tol.priceBasisPoints());
                                assertThat(i.amount().subtract(e.amount()).abs())
                                        .isLessThanOrEqualTo(
                                                tol.amountAbsolute()
                                                        .min(
                                                                i.amount()
                                                                        .abs()
                                                                        .multiply(
                                                                                tol
                                                                                        .amountRelative())));
                                long days =
                                        Math.abs(
                                                calendar.businessDaysBetween(
                                                        i.settleDate().isBefore(e.settleDate())
                                                                ? i.settleDate()
                                                                : e.settleDate(),
                                                        i.settleDate().isBefore(e.settleDate())
                                                                ? e.settleDate()
                                                                : i.settleDate()));
                                assertThat(days).isLessThanOrEqualTo(tol.dateBusinessDays());
                            }
                            case R2A ->
                                    assertThat(
                                                    i.closingBalance()
                                                            .subtract(e.closingBalance())
                                                            .abs())
                                            .isLessThanOrEqualTo(
                                                    tol.amountAbsolute()
                                                            .min(
                                                                    i.closingBalance()
                                                                            .abs()
                                                                            .multiply(
                                                                                    tol
                                                                                            .amountRelative())));
                        }
                    }
                }
    }

    private static MatchContext randomContext() throws Exception {
        var xref = new StringBuilder("source_id,external_security_id,security_id\n");
        for (int i = 0; i < 4; i++)
            xref.append("PB_A,EXT_S").append(i).append(",S").append(i).append('\n');
        return new MatchContext(
                MatchRules.fromYaml(Files.newInputStream(Path.of("../config/match-rules.yml"))),
                SecurityXref.fromCsv(
                        new java.io.ByteArrayInputStream(
                                xref.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8))),
                BusinessCalendar.fromYaml(Files.newInputStream(Path.of("../config/holidays.yml"))));
    }

    private static Sample sample(ReconType type, int trial, Random random) {
        int internalCount = 1 + random.nextInt(6);
        int externalCount = 1 + random.nextInt(6);
        var internal = new ArrayList<MatchRecord>();
        var external = new ArrayList<MatchRecord>();
        for (int i = 0; i < internalCount; i++)
            internal.add(randomRecord(type, "T" + trial + "I" + i, Side.INT, random));
        for (int i = 0; i < externalCount; i++)
            external.add(randomRecord(type, "T" + trial + "E" + i, Side.EXT, random));
        external.set(0, nearbyCounterpart(type, internal.get(0), "T" + trial + "E0", random));
        if (type == ReconType.R1 || type == ReconType.R3) {
            var first = external.get(0);
            if (random.nextInt(4) == 0) external.add(copyWithId(first, "T" + trial + "EDUP"));
            if (random.nextInt(8) == 0)
                external.set(
                        external.size() - 1,
                        withSecurity(external.get(external.size() - 1), "UNMAPPED"));
        }
        var all = new ArrayList<MatchRecord>(internal);
        all.addAll(external);
        return new Sample(
                new MatchInput(
                        type, "F", LocalDate.of(2026, 12, 23), internal, external, List.of()),
                List.copyOf(all));
    }

    private static MatchRecord randomRecord(ReconType type, String id, Side side, Random random) {
        String source =
                switch (type) {
                    case R1 -> side == Side.INT ? "INT_POS" : "PB_A";
                    case R3 -> side == Side.INT ? "INT_TRD" : "PB_A";
                    case R2A, R2B -> side == Side.INT ? "INT_CASH" : "CUST_A";
                    case R4, R5 -> throw new IllegalArgumentException("Separate book fixtures");
                };
        String account = "A" + random.nextInt(2);
        String ccy = List.of("USD", "EUR", "GBP").get(random.nextInt(3));
        int securityIndex = random.nextInt(4);
        String security = side == Side.INT ? "S" + securityIndex : "EXT_S" + securityIndex;
        if (type == ReconType.R1)
            return record(
                    id,
                    side,
                    source,
                    account,
                    security,
                    ccy,
                    null,
                    null,
                    null,
                    null,
                    new BigDecimal(100 + random.nextInt(500)),
                    new BigDecimal(10 + random.nextInt(40)),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null);
        if (type == ReconType.R3) {
            LocalDate tradeDate = LocalDate.of(2026, 12, 23);
            LocalDate settleDate = tradeDate.plusDays(1 + random.nextInt(7));
            return record(
                    id,
                    side,
                    source,
                    account,
                    security,
                    ccy,
                    random.nextBoolean() ? "BUY" : "SELL",
                    tradeDate,
                    settleDate,
                    null,
                    new BigDecimal(100 + random.nextInt(500)),
                    new BigDecimal(10 + random.nextInt(40)),
                    new BigDecimal(1000 + random.nextInt(5000)),
                    null,
                    null,
                    null,
                    null,
                    null);
        }
        if (type == ReconType.R2B) {
            LocalDate valueDate = LocalDate.of(2026, 12, 23).plusDays(random.nextInt(8));
            String movement = List.of("FEE", "INTEREST", "TRANSFER").get(random.nextInt(3));
            return record(
                    id,
                    side,
                    source,
                    account,
                    null,
                    ccy,
                    null,
                    null,
                    null,
                    valueDate,
                    null,
                    null,
                    new BigDecimal(random.nextInt(2001) - 1000),
                    movement,
                    "REF" + random.nextInt(3),
                    null,
                    null,
                    null);
        }
        BigDecimal opening = new BigDecimal(random.nextInt(10000));
        return record(
                id,
                side,
                source,
                account,
                null,
                ccy,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                opening,
                opening.add(new BigDecimal(random.nextInt(2001) - 1000)));
    }

    private static MatchRecord nearbyCounterpart(
            ReconType type, MatchRecord internal, String id, Random random) {
        String ccy =
                random.nextInt(8) == 0
                        ? List.of("USD", "EUR", "GBP").get(random.nextInt(3))
                        : internal.ccy();
        if (type == ReconType.R1) {
            BigDecimal quantity =
                    internal.quantity()
                            .add(new BigDecimal(random.nextInt(31) - 15).movePointLeft(4));
            BigDecimal price =
                    internal.price() == null
                            ? new BigDecimal("10")
                            : internal.price()
                                    .multiply(
                                            BigDecimal.ONE.add(
                                                    new BigDecimal(random.nextInt(11) - 5)
                                                            .divide(new BigDecimal("10000"))));
            return record(
                    id,
                    Side.EXT,
                    "PB_A",
                    internal.accountId(),
                    "EXT_" + internal.securityId(),
                    ccy,
                    null,
                    null,
                    null,
                    null,
                    quantity,
                    price,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null);
        }
        if (type == ReconType.R3) {
            BigDecimal quantity =
                    internal.quantity()
                            .add(new BigDecimal(random.nextInt(31) - 15).movePointLeft(4));
            BigDecimal price =
                    internal.price()
                            .multiply(
                                    BigDecimal.ONE.add(
                                            new BigDecimal(random.nextInt(5) - 2)
                                                    .divide(new BigDecimal("10000"))));
            BigDecimal amount =
                    internal.amount().add(new BigDecimal(random.nextInt(5) - 2).movePointLeft(2));
            LocalDate settle = internal.settleDate().plusDays(random.nextInt(5) - 2);
            return record(
                    id,
                    Side.EXT,
                    "PB_A",
                    internal.accountId(),
                    "EXT_" + internal.securityId(),
                    ccy,
                    internal.tradeSide(),
                    internal.tradeDate(),
                    settle,
                    null,
                    quantity,
                    price,
                    amount,
                    null,
                    null,
                    internal.blockId(),
                    null,
                    null);
        }
        if (type == ReconType.R2B) {
            BigDecimal amount =
                    internal.amount().add(new BigDecimal(random.nextInt(11) - 5).movePointLeft(2));
            LocalDate date = internal.valueDate().plusDays(random.nextInt(5) - 2);
            return record(
                    id,
                    Side.EXT,
                    "CUST_A",
                    internal.accountId(),
                    null,
                    ccy,
                    null,
                    null,
                    null,
                    date,
                    null,
                    null,
                    amount,
                    internal.movementType(),
                    internal.ref(),
                    null,
                    null,
                    null);
        }
        BigDecimal closing =
                internal.closingBalance()
                        .add(new BigDecimal(random.nextInt(11) - 5).movePointLeft(2));
        return record(
                id,
                Side.EXT,
                "CUST_A",
                internal.accountId(),
                null,
                ccy,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                internal.openingBalance(),
                closing);
    }

    private static MatchRecord record(
            String id,
            Side side,
            String source,
            String account,
            String security,
            String ccy,
            String tradeSide,
            LocalDate tradeDate,
            LocalDate settleDate,
            LocalDate valueDate,
            BigDecimal quantity,
            BigDecimal price,
            BigDecimal amount,
            String movement,
            String ref,
            String block,
            BigDecimal opening,
            BigDecimal closing) {
        return new MatchRecord(
                id,
                side,
                source,
                "F",
                account,
                security,
                ccy,
                tradeSide,
                tradeDate,
                settleDate,
                valueDate,
                quantity,
                price,
                amount,
                movement,
                ref,
                block,
                opening,
                closing);
    }

    private static MatchRecord copyWithId(MatchRecord r, String id) {
        return new MatchRecord(
                id,
                r.side(),
                r.sourceId(),
                r.fundId(),
                r.accountId(),
                r.securityId(),
                r.ccy(),
                r.tradeSide(),
                r.tradeDate(),
                r.settleDate(),
                r.valueDate(),
                r.quantity(),
                r.price(),
                r.amount(),
                r.movementType(),
                r.ref(),
                r.blockId(),
                r.openingBalance(),
                r.closingBalance());
    }

    private static MatchRecord withSecurity(MatchRecord r, String security) {
        return new MatchRecord(
                r.recordId(),
                r.side(),
                r.sourceId(),
                r.fundId(),
                r.accountId(),
                security,
                r.ccy(),
                r.tradeSide(),
                r.tradeDate(),
                r.settleDate(),
                r.valueDate(),
                r.quantity(),
                r.price(),
                r.amount(),
                r.movementType(),
                r.ref(),
                r.blockId(),
                r.openingBalance(),
                r.closingBalance());
    }

    private static void assertConserved(List<MatchRecord> input, Run run) {
        var seen = new ArrayList<String>();
        for (var r : run.results.values()) {
            for (var m : r.matches()) {
                seen.addAll(m.internalIds());
                seen.addAll(m.externalIds());
            }
            for (var b : r.breaks()) {
                seen.addAll(b.internalIds());
                seen.addAll(b.externalIds());
            }
        }
        var expected = input.stream().map(MatchRecord::recordId).sorted().toList();
        assertThat(seen.stream().sorted().toList()).isEqualTo(expected);
    }

    private static void assertSourceConserved(List<K1Day1OracleTest.Source> input, Run run) {
        assertConserved(input.stream().map(K1Day1OracleTest.Source::record).toList(), run);
    }
}
