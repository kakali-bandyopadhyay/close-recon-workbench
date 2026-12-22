package dev.closerecon.core.lots;

import static dev.closerecon.core.BookFixtures.*;
import static dev.closerecon.core.lots.ReliefMethod.*;
import static dev.closerecon.core.model.ReasonCode.*;
import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.match.*;
import dev.closerecon.core.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Stream;

class TaxLotOracleTest {
    static Stream<String> cases() throws IOException {
        return rows("r5_context").stream().map(r -> r[0] + "/" + r[1]);
    }

    static List<String[]> data(String file, String key) throws IOException {
        return rows("r5_" + file).stream().filter(r -> (r[0] + "/" + r[1]).equals(key)).toList();
    }

    static Map<String, ReliefMethod> override(String key, String method) {
        return method.isEmpty() ? Map.of() : Map.of(key, ReliefMethod.valueOf(method));
    }

    static TaxLotInput input(String key) throws IOException {
        var c = data("context", key).getFirst();
        var date = LocalDate.parse(c[1]);
        var i = new ArrayList<LotRecord>();
        var a = new ArrayList<LotRecord>();
        for (var r : data("lots", key)) (r[2].equals("IBOR") ? i : a).add(lot(r));
        var policy = new ReliefPolicy(ReliefMethod.valueOf(c[2]), ReliefMethod.valueOf(c[3]),
                override(c[4], c[5]), override(c[4], c[6]));
        var positions = new ArrayList<AborPositionRecord>();
        if (!c[7].isBlank())
            positions.add(new AborPositionRecord(a.getFirst().sourceRecord(),
                    a.stream().map(LotRecord::remainingQty).reduce(BigDecimal.ZERO, BigDecimal::add),
                    decimal(c[7]), null, null, null, decimal(c[8]), null, null));
        var source = i.getFirst().sourceRecord();
        var sells = data("sells", key).stream().map(r -> trade(
                feed(r[2], SourceId.INT_TRD, source.accountId(), source.securityId(), source.currency(), date),
                "SELL", r[4], r[3], r[5])).toList();
        return new TaxLotInput(FUND, date, i, a, positions, sells, policy);
    }

    @ParameterizedTest
    @MethodSource("cases")
    void matchesEveryOutcome(String key) throws IOException {
        var input = input(key);
        var result = TaxLotReconciler.reconcile(input, context());
        var expected = new ArrayList<List<String>>();
        for (var r : data("expected", key)) {
            if (r[2].equals("BREAK") && !r[3].equals("book") && !r[3].equals("5"))
                r[10] = r[11] = r[12] = "";
            expected.add(Arrays.asList(r).subList(2, 14));
        }
        var actual = new ArrayList<List<String>>();
        for (var m : result.matches())
            actual.add(List.of("MATCH", m.pass().csv(), "", "", String.join("|", m.internalIds()),
                    String.join("|", m.externalIds()), Objects.toString(m.score(), ""), "", "", "", "", ""));
        for (var b : result.breaks()) {
            var d = b.core();
            boolean bucket = d.pass() == PassLabel.P5 || d.pass() == PassLabel.BOOK;
            assertThat(b.component()).isNull();
            assertThat(d.breakKey()).isEqualTo(BreakKeys.of(ReconType.R5, FUND, d.accountId(),
                    d.securityOrRef(), ReasonFamily.of(d.reason()), b.detailIdentity()));
            actual.add(List.of("BREAK", d.pass().csv(), d.reason().name(),
                    String.join("|", d.secondary().stream().map(Enum::name).toList()),
                    String.join("|", d.internalIds()), String.join("|", d.externalIds()), "",
                    b.detailIdentity(), bucket ? money(d.signedDiff()) : "", money(b.usdEffect()),
                    Objects.toString(b.usdEffectStatus(), ""), details(b)));
            if (d.pass() == PassLabel.P5) {
                var replaced = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, input.iborLots(),
                        input.aborLots(), List.of(), List.of(), input.policy()), context());
                assertThat(b.linkedBreakKeys()).containsExactlyElementsOf(replaced.breaks().stream()
                        .map(old -> old.core().breakKey()).sorted().toList());
            } else assertThat(b.linkedBreakKeys()).isEmpty();
        }
        for (var warning : result.warnings())
            actual.add(List.of("WARNING", "", warning.code(), "", "", "", "", "", "", "", "",
                    "message_id=" + warning.messageId()));
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }

    private static List<LotRecord> swap(List<LotRecord> lots, FeedRecord feed) {
        return lots.stream().map(l -> new LotRecord(feed, l.lotId(), l.openTradeDate(),
                l.openTradeTime(), l.openSeq(), l.openQty(), l.unitCost(), l.remainingQty(),
                l.relievedQtyToday(), l.status())).toList();
    }

    @Test
    void sameMethodNeverDiagnosesMismatch() throws IOException {
        var x = input("T13/" + DATE);
        var swapped = new TaxLotInput(FUND, DATE,
                swap(x.aborLots(), x.iborLots().getFirst().sourceRecord()),
                swap(x.iborLots(), x.aborLots().getFirst().sourceRecord()), List.of(),
                x.trades(), new ReliefPolicy(FIFO, FIFO, Map.of(), Map.of()));
        assertThat(TaxLotReconciler.reconcile(swapped, context()).breaks())
                .extracting(b -> b.core().reason()).containsExactlyInAnyOrder(MISSING_EXTERNAL, MISSING_INTERNAL);
    }

    @Test
    void positionAloneHasZeroInternalCostAndUnmappedPositionsAreSkipped() throws IOException {
        var x = input("T10/" + DATE);
        var unknown = new AborPositionRecord(feed("unknown", SourceId.ABOR, "ACC", "AB-9999", "GBP", DATE),
                decimal("100"), decimal("800"), null, null, null, decimal("1"), null, null);
        var result = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, List.of(), List.of(),
                List.of(unknown, x.aborPositions().getFirst()), List.of(), x.policy()), context());
        assertThat(result.breaks()).hasSize(1);
        assertThat(result.breaks().getFirst().core().signedDiff()).isEqualByComparingTo("-4980");
    }

    @Test
    void mismatchWithoutPositionRetainsLocalShiftAndNullBookDifferences() throws IOException {
        var x = input("T13/" + DATE);
        var result = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, x.iborLots(),
                x.aborLots(), List.of(), x.trades(), x.policy()), context());
        assertThat(result.breaks()).hasSize(1);
        var mismatch = result.breaks().getFirst();
        assertThat(mismatch.core().signedDiff()).isEqualByComparingTo("800");
        assertThat(mismatch.usdEffect()).isNull();
        assertThat(mismatch.usdEffectStatus().name()).isEqualTo("INPUT_INVALID");
        assertThat(mismatch.details()).containsEntry("fx_flag", "FX_INVALID")
                .containsEntry("book_cost_diff_local", null).containsEntry("book_cost_diff_usd", null);
    }

    @Test
    void specificReplayCannotDuplicateWarningsOrSuppressLotBreaks() throws IOException {
        var x = input("T13/" + DATE);
        var policy = new ReliefPolicy(FIFO, SPECIFIC_ID, Map.of(), Map.of());
        var result = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, x.iborLots(),
                x.aborLots(), x.aborPositions(), x.trades(), policy), context());
        assertThat(result.warnings()).extracting(ReliefWarning::code)
                .containsExactly("SPECIFIC_ID_REF_UNKNOWN", "LOT_SHORTFALL");
        assertThat(result.breaks()).extracting(b -> b.core().reason())
                .containsExactlyInAnyOrder(MISSING_EXTERNAL, MISSING_INTERNAL, BOOK_COST_DIFF);
    }

    @Test
    void bookCostUsesBothStrictThresholdsAndHandlesZeroCost() throws IOException {
        var x = input("T01/" + DATE);
        var ctx = context();
        for (String cost : List.of("4999", "5001", "4998.99", "0")) {
            var p = new AborPositionRecord(x.aborLots().getFirst().sourceRecord(), decimal("100"),
                    decimal(cost), null, null, null, decimal("1"), null, null);
            var result = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, x.iborLots(),
                    x.aborLots(), List.of(p), x.trades(), x.policy()), ctx);
            assertThat(result.breaks()).hasSize(cost.equals("4999") || cost.equals("5001") ? 0 : 1);
        }
        var high = input("T09/" + DATE);
        var p = new AborPositionRecord(high.aborLots().getFirst().sourceRecord(), decimal("300"),
                decimal("15001.49"), null, null, null, decimal("1"), null, null);
        var result = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, high.iborLots(),
                high.aborLots(), List.of(p), high.trades(), high.policy()), ctx);
        assertThat(result.breaks()).extracting(b -> b.core().reason()).doesNotContain(BOOK_COST_DIFF);
    }

    @Test
    void validatesSalesEvenWithoutLots() throws IOException {
        var x = input("T17/" + DATE);
        var result = TaxLotReconciler.reconcile(new TaxLotInput(FUND, DATE, List.of(), List.of(),
                List.of(), x.trades(), x.policy()), context());
        assertThat(result.warnings()).extracting(ReliefWarning::code)
                .containsExactly("SPECIFIC_ID_REF_UNKNOWN", "LOT_SHORTFALL");
    }
}
