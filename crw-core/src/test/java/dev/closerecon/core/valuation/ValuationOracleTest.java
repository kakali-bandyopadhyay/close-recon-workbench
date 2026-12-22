package dev.closerecon.core.valuation;

import static dev.closerecon.core.BookFixtures.*;
import static dev.closerecon.core.model.ReasonCode.*;
import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.match.*;
import dev.closerecon.core.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.stream.Stream;

class ValuationOracleTest {
    static Stream<String> cases() throws IOException {
        return rows("r4_positions").stream().map(r -> r[0]).distinct();
    }

    static Map<String, SecurityTerms> terms() throws IOException {
        return SecurityTerms.fromCsv(Files.newInputStream(Path.of("../fixtures/k3_security_terms.csv")));
    }

    static PositionValuationInput input(String id) throws IOException {
        var positions = new ArrayList<PositionRecord>();
        var valuations = new ArrayList<IborValuationRecord>();
        var abor = new ArrayList<AborPositionRecord>();
        for (var r : rows("r4_positions")) {
            if (!id.equals(r[0])) continue;
            if ("IBOR".equals(r[1])) {
                positions.add(new PositionRecord(feed(r[2], SourceId.INT_POS, r[3], r[4], r[5], DATE),
                        decimal(r[6]), null));
                if (r[7].equals("Y"))
                    valuations.add(new IborValuationRecord(
                            feed("val-" + id, SourceId.INT_IBOR, r[3], r[4], r[5], DATE),
                            decimal(r[8]), optional(r[9]), instant(r[10]), decimal(r[11]),
                            decimal(r[12]), optional(r[13])));
            } else {
                abor.add(new AborPositionRecord(feed(r[2], SourceId.ABOR, r[3], r[4], r[5], DATE),
                        decimal(r[6]), null, decimal(r[8]), optional(r[9]), instant(r[10]),
                        decimal(r[11]), decimal(r[12]), optional(r[13])));
            }
        }
        var trades = rows("r4_trades").stream().filter(t -> id.equals(t[0])).map(t -> {
            var f = positions.getFirst().sourceRecord();
            return trade(feed(t[1], SourceId.INT_TRD, f.accountId(), f.securityId(), f.currency(), DATE),
                    t[2], t[3], t[4], "");
        }).toList();
        return new PositionValuationInput(FUND, DATE, positions, valuations, abor, trades,
                Instant.parse("2026-12-23T21:00:00Z"), terms());
    }

    private static String alias(String label) {
        return label.isBlank() ? "" : uuid(label).toString();
    }

    @ParameterizedTest
    @MethodSource("cases")
    void componentRowsAndBridgeMatch(String id) throws IOException {
        var input = input(id);
        var result = PositionValuationReconciler.reconcile(input, context());
        var expected = new ArrayList<List<String>>();
        for (var r : rows("r4_expected")) {
            if (!id.equals(r[0])) continue;
            if (r[2].isEmpty()) r[6] = r[7] = "";
            r[4] = alias(r[4]);
            r[5] = alias(r[5]);
            expected.add(Arrays.asList(r).subList(1, 9));
        }
        var actual = new ArrayList<List<String>>();
        for (var m : result.matches()) {
            assertThat(m.pass()).isEqualTo(PassLabel.P1);
            actual.add(List.of("MATCH", "", "", String.join("|", m.internalIds()),
                    String.join("|", m.externalIds()), "", "", ""));
        }
        for (var b : result.breaks()) {
            var core = b.core();
            actual.add(List.of("BREAK", Objects.toString(b.component(), ""), core.reason().name(),
                    String.join("|", core.internalIds()), String.join("|", core.externalIds()),
                    money(b.usdEffect()), Objects.toString(b.usdEffectStatus(), ""), details(b)));
            assertThat(b.detailIdentity()).isEmpty();
            assertThat(core.secondary()).isEmpty();
            if (b.component() != null) {
                assertThat(core.pass()).isEqualTo(PassLabel.COMPONENT);
                if (b.component().equals("QTY"))
                    assertThat(core.signedDiff()).isEqualByComparingTo(input.positions().getFirst()
                            .quantity().subtract(input.aborPositions().getFirst().quantity()));
                else assertThat(core.signedDiff()).isNull();
            }
            if (core.reason() == TIMING_EXPLAINED)
                assertThat(b.explainingMessageIds()).containsExactlyElementsOf(input.trades().stream()
                        .map(t -> t.sourceRecord().identity().messageId().toString()).sorted().toList());
            else assertThat(b.explainingMessageIds()).isEmpty();
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        var bridges = rows("r4_bridge").stream().filter(r -> id.equals(r[0])).toList();
        assertThat(result.bridges()).hasSize(bridges.size());
        if (!bridges.isEmpty()) {
            var b = result.bridges().getFirst();
            var f = input.positions().getFirst().sourceRecord();
            assertThat(List.of(b.accountId(), b.securityId(), b.ccy()))
                    .containsExactly(f.accountId(), f.securityId(), f.currency());
            assertThat(bridges.getFirst()).containsExactly(id, b.available() ? "Y" : "N",
                    money(b.mvIborUsd()), money(b.mvAborUsd()), money(b.qtyEffectUsd()),
                    money(b.priceEffectUsd()), money(b.fxEffectUsd()), money(b.unattributedUsd()));
        }
    }

    @Test
    void missingAccrualIsComparedAsZeroAndRetainedAsNull() throws IOException {
        var x = input("V16");
        var v = x.iborValuations().getFirst();
        var missing = new IborValuationRecord(v.sourceRecord(), v.price(), v.priceSource(),
                v.priceTime(), v.fxToUsd(), null, null);
        var result = PositionValuationReconciler.reconcile(new PositionValuationInput(FUND, DATE,
                x.positions(), List.of(missing), x.aborPositions(), x.trades(),
                x.aborTradeCutoff(), x.securityTerms()), context());
        var b = result.breaks().getFirst();
        assertThat(b.details()).containsEntry("ai_ibor", null);
        assertThat(b.usdEffect()).isEqualByComparingTo("-13750");
    }

    @Test
    void exactTolerancesStayInTheBridgeAndUseAborAsDenominator() throws IOException {
        var x = input("V03");
        var v = x.iborValuations().getFirst();
        var internal = new IborValuationRecord(v.sourceRecord(), decimal("99.95"), v.priceSource(),
                v.priceTime(), decimal("1.09989"), decimal("1"), null);
        var result = PositionValuationReconciler.reconcile(new PositionValuationInput(FUND, DATE,
                x.positions(), List.of(internal), x.aborPositions(), x.trades(),
                x.aborTradeCutoff(), x.securityTerms()), context());
        assertThat(result.breaks()).isEmpty();
        assertThat(result.matches()).hasSize(1);
        var b = result.bridges().getFirst();
        assertThat(b.unattributedUsd()).isEqualByComparingTo(b.mvIborUsd().subtract(b.mvAborUsd()));
    }

    @Test
    void couponAndMonthEndConventions() throws IOException {
        var terms = terms().get("ZZ0000000081");
        var values = Map.of("30/360", "13611.11", "ACT/360", "13750.00", "ACT/365F", "13561.64");
        values.forEach((name, expected) -> {
            var basis = DayCount.parse(name).orElseThrow();
            assertThat(money(AccruedInterest.of(terms, decimal("1000"), basis, DATE))).isEqualTo(expected);
        });
        var start = LocalDate.of(2026, 8, 31);
        var end = LocalDate.of(2026, 12, 31);
        assertThat(DayCount.THIRTY_360.days(start, end)).isEqualTo(120);
        assertThat(DayCount.ACT_360.days(start, end)).isEqualTo(122);
        assertThat(DayCount.parse("ACT/ACT")).isEmpty();
    }
}
