package dev.closerecon.core.match;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;

class MatcherRuleRegressionTest {
    private static MatchContext context;

    @BeforeAll
    static void setup() throws Exception {
        context =
                new MatchContext(
                        MatchRules.fromYaml(
                                Files.newInputStream(Path.of("../config/match-rules.yml"))),
                        SecurityXref.fromCsv(
                                new ByteArrayInputStream(
                                        "source_id,external_security_id,security_id\nPB_A,S,S\n"
                                                .getBytes())),
                        BusinessCalendar.fromYaml(
                                Files.newInputStream(Path.of("../config/holidays.yml"))));
    }

    @Test
    void r1Pass2IgnoresPriceButRaisesWarning() {
        var i =
                row(
                        "I1", Side.INT, "INT_POS", "A", "S", "USD", "200", "100", null, null, null,
                        null);
        var e =
                row(
                        "E1",
                        Side.EXT,
                        "PB_A",
                        "A",
                        "S",
                        "USD",
                        "200.0005",
                        "100.1",
                        null,
                        null,
                        null,
                        null);
        var result = matcher(ReconType.R1, List.of(i), List.of(e), List.of());
        assertThat(result.matches())
                .singleElement()
                .satisfies(
                        m -> {
                            assertThat(m.pass()).isEqualTo(PassLabel.P2);
                            assertThat(m.score()).isEqualByComparingTo("0.500000");
                            assertThat(m.warnings()).contains("PRICE_WARNING");
                        });
    }

    @Test
    void r2bPass2bUsesOnlyOutOfToleranceDifferences() {
        var i = cash("I1", Side.INT, "1000.00", "2026-12-23", "FEE", "X", "USD");
        var e = cash("E1", Side.EXT, "1000.01", "2026-12-28", "FEE", "X", "USD");
        var result = matcher(ReconType.R2B, List.of(i), List.of(e), List.of());
        assertThat(result.breaks())
                .singleElement()
                .satisfies(
                        b -> {
                            assertThat(b.reason()).isEqualTo(ReasonCode.VALUE_DATE_DIFF);
                            assertThat(b.secondary()).isEmpty();
                            assertThat(b.signedDiff()).isEqualByComparingTo("-0.01");
                        });
    }

    @Test
    void r3Pass2bIgnoresInToleranceQuantityDifference() {
        var i = trade("I1", Side.INT, "1000", "25", "25000", "2026-12-24");
        var e = trade("E1", Side.EXT, "1000.0004", "25", "25000", "2026-12-30");
        var result = matcher(ReconType.R3, List.of(i), List.of(e), List.of());
        assertThat(result.breaks())
                .singleElement()
                .satisfies(
                        b -> {
                            assertThat(b.reason()).isEqualTo(ReasonCode.SETTLE_DATE_DIFF);
                            assertThat(b.secondary()).isEmpty();
                        });
    }

    @Test
    void pass4RequiresOneRecordPerSideForTheCurrencylessKey() {
        var i1 =
                row(
                        "I1", Side.INT, "INT_POS", "A", "S", "USD", "100", null, null, null, null,
                        null);
        var i2 =
                row(
                        "I2", Side.INT, "INT_POS", "A", "S", "GBP", "100", null, null, null, null,
                        null);
        var e1 = row("E1", Side.EXT, "PB_A", "A", "S", "EUR", "100", null, null, null, null, null);
        var result = matcher(ReconType.R1, List.of(i1, i2), List.of(e1), List.of());
        assertThat(result.breaks())
                .hasSize(3)
                .allSatisfy(b -> assertThat(b.reason()).isNotEqualTo(ReasonCode.CCY_MISMATCH));
    }

    @Test
    void r2aExplanationRequiresSameCurrencyAsR2bBreak() {
        var unrelated =
                new Break(
                        PassLabel.P2B,
                        ReasonCode.AMOUNT_DIFF,
                        List.of(),
                        null,
                        List.of("RI"),
                        List.of("RE"),
                        new BigDecimal("25.00"),
                        "ACC-X",
                        "REF-X",
                        "bk",
                        "EUR");
        var i =
                new MatchRecord(
                        "I1",
                        Side.INT,
                        "INT_CASH",
                        "F",
                        "ACC-X",
                        null,
                        "USD",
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
                        BigDecimal.ZERO,
                        new BigDecimal("125"));
        var e =
                new MatchRecord(
                        "E1",
                        Side.EXT,
                        "CUST_A",
                        "F",
                        "ACC-X",
                        null,
                        "USD",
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
                        BigDecimal.ZERO,
                        new BigDecimal("100"));
        var result = matcher(ReconType.R2A, List.of(i), List.of(e), List.of(unrelated));
        assertThat(result.breaks())
                .singleElement()
                .satisfies(
                        b -> {
                            assertThat(b.explained()).isFalse();
                            assertThat(b.ccy()).isEqualTo("USD");
                        });
    }

    private static MatchResult matcher(
            ReconType type, List<MatchRecord> i, List<MatchRecord> e, List<Break> r2b) {
        return new Matcher()
                .match(new MatchInput(type, "F", LocalDate.of(2026, 12, 23), i, e, r2b), context);
    }

    private static MatchRecord row(
            String id,
            Side side,
            String source,
            String account,
            String security,
            String ccy,
            String qty,
            String price,
            String tradeSide,
            String tradeDate,
            String settleDate,
            String amount) {
        return new MatchRecord(
                id,
                side,
                source,
                "F",
                account,
                security,
                ccy,
                tradeSide,
                date(tradeDate),
                date(settleDate),
                null,
                dec(qty),
                dec(price),
                dec(amount),
                null,
                null,
                null,
                null,
                null);
    }

    private static MatchRecord cash(
            String id,
            Side side,
            String amount,
            String valueDate,
            String movement,
            String ref,
            String ccy) {
        return new MatchRecord(
                id,
                side,
                side == Side.INT ? "INT_CASH" : "CUST_A",
                "F",
                "A",
                null,
                ccy,
                null,
                null,
                null,
                date(valueDate),
                null,
                null,
                dec(amount),
                movement,
                ref,
                null,
                null,
                null);
    }

    private static MatchRecord trade(
            String id, Side side, String qty, String price, String amount, String settleDate) {
        return new MatchRecord(
                id,
                side,
                side == Side.INT ? "INT_TRD" : "PB_A",
                "F",
                "A",
                "S",
                "USD",
                "BUY",
                LocalDate.of(2026, 12, 23),
                date(settleDate),
                null,
                dec(qty),
                dec(price),
                dec(amount),
                null,
                null,
                null,
                null,
                null);
    }

    private static BigDecimal dec(String s) {
        return s == null ? null : new BigDecimal(s);
    }

    private static LocalDate date(String s) {
        return s == null ? null : LocalDate.parse(s);
    }
}
