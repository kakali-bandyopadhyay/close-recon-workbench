package dev.closerecon.core.match;

import static dev.closerecon.core.BookFixtures.*;
import static dev.closerecon.core.model.ReasonCode.*;
import static dev.closerecon.core.model.ReconType.*;
import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.*;
import java.util.stream.IntStream;

class BookMatcherTest {
    private static MatchResult run(ReconType type, List<MatchRecord> i, List<MatchRecord> a)
            throws IOException {
        return new Matcher().match(new MatchInput(type, FUND, DATE, i, a, List.of()), context());
    }

    private static MatchRecord row(String id, String qty, String price, String ccy) {
        boolean internal = id.startsWith("I:");
        return new MatchRecord(id, internal ? Side.INT : Side.EXT, internal ? "INT_IBOR" : "ABOR",
                FUND, "ACC", internal ? "ZZ0000000016" : "AB-0001", ccy, null, DATE, null,
                null, decimal(qty), decimal(price), null, null, id, null, null, null);
    }

    @Test
    void scoreUsesBothQuantityAndIborUnitCost() throws IOException {
        var result = run(R5, List.of(row("I:1", "100", "50", "USD")),
                List.of(row("A:X", "100.0005", "50.002", "USD")));
        assertThat(result.matches().getFirst().score()).isEqualByComparingTo("0.900000");
    }

    @Test
    void quantityPrecedesCostAndKeepsItsSignAndPrecision() throws IOException {
        var result = run(R5, List.of(row("I:1", "100", "50", "USD")),
                List.of(row("A:X", "100.002", "51", "USD")));
        var b = result.breaks().getFirst();
        assertThat(b.reason()).isEqualTo(QTY_DIFF);
        assertThat(b.secondary()).containsExactly(LOT_COST_DIFF);
        assertThat(b.signedDiff()).isEqualByComparingTo("-0.002");
    }

    @ParameterizedTest
    @ValueSource(strings = {"R4", "R5"})
    void crossCurrencyRequiresQuantityAgreement(ReconType type) throws IOException {
        var i = List.of(row("I:1", "100", "50", "USD"));
        var result = run(type, i, List.of(row("A:X", "101", "50", "EUR")));
        assertThat(result.breaks()).extracting(Break::reason)
                .containsExactlyInAnyOrder(MISSING_EXTERNAL, MISSING_INTERNAL);
        assertThat(result.breaks().getFirst().signedDiff()).isEqualByComparingTo("-101");
        var cross = run(type, i, List.of(row("A:X", "100.001", "51", "EUR")));
        assertThat(cross.breaks()).extracting(Break::reason).containsExactly(CCY_MISMATCH);
        assertThat(cross.breaks().getFirst().signedDiff()).isNull();
    }

    @Test
    void splitRejectsExcessCostOrQuantityEvenWithNullAmounts() throws IOException {
        var target = List.of(row("A:X", "100", "49.995", "USD"));
        var first = row("I:1", "60", "50", "USD");
        var good = run(R5, List.of(first, row("I:2", "40", "50", "USD")), target);
        assertThat(good.matches()).extracting(Match::pass).containsExactly(PassLabel.P3);
        assertThat(run(R5, List.of(first, row("I:2", "40", "51", "USD")), target).matches()).isEmpty();
        assertThat(run(R5, List.of(first, row("I:2", "41", "50", "USD")), target).matches()).isEmpty();
    }

    @Test
    void splitUsesQuantityResidual() throws IOException {
        var result = run(R5, List.of(row("I:1", "100", "50", "USD")),
                List.of(row("A:X", "50", "50", "USD"), row("A:Y", "50", "50", "USD"),
                        row("A:Z", "50.0005", "50", "USD")));
        assertThat(result.matches().getFirst().externalIds()).containsExactly("A:X", "A:Y");
        assertThat(result.breaks()).extracting(Break::reason).containsExactly(MISSING_INTERNAL);
        assertThat(result.breaks().getFirst().externalIds()).containsExactly("A:Z");
    }

    @Test
    void splitLimitsAndTiesRetainAllParticipants() throws IOException {
        var target = List.of(row("I:1", "100", "50", "USD"));
        var candidates = IntStream.range(0, 9)
                .mapToObj(i -> row("A:" + i, "50", "50", "USD")).toList();
        var tie = run(R5, target, candidates.subList(0, 3)).breaks().getFirst();
        assertThat(tie.reason()).isEqualTo(MANY_TO_ONE_AMBIGUOUS);
        assertThat(tie.externalIds()).hasSize(3);
        var limit = run(R5, target, candidates).breaks().getFirst();
        assertThat(limit.reason()).isEqualTo(MANY_TO_ONE_UNRESOLVED);
        assertThat(limit.externalIds()).hasSize(9);
    }

    @Test
    void positionPairingDefersAllComponentsAndQuarantinesUnmappedIds() throws IOException {
        var i = List.of(row("I:1", "100", "50", "USD"));
        var paired = run(R4, i, List.of(row("A:X", "90", "0", "USD")));
        assertThat(paired.matches()).extracting(Match::pass).containsExactly(PassLabel.P1);
        assertThat(paired.matches().getFirst().score()).isNull();
        var feed = feed("a", SourceId.ABOR, "ACC", "AB-9999", "USD", DATE);
        var unmapped = MatchRecord.of(new AborPositionRecord(feed, decimal("90"), null,
                null, null, null, null, null, null));
        assertThat(run(R4, i, List.of(unmapped)).breaks()).extracting(Break::reason)
                .containsExactlyInAnyOrder(SECURITY_ID_UNMAPPED, MISSING_EXTERNAL);
    }

    @ParameterizedTest
    @ValueSource(strings = {"T01","T02","T03","T04","T05","T06","T07","T08","T09","T20"})
    void matchesLotFixtures(String id) throws IOException {
        var lots = rows("r5_lots").stream().filter(r -> id.equals(r[0])).toList();
        var i = lots.stream().filter(r -> "IBOR".equals(r[2]))
                .map(r -> MatchRecord.of(lot(r), Side.INT)).toList();
        var a = lots.stream().filter(r -> "ABOR".equals(r[2]))
                .map(r -> MatchRecord.of(lot(r), Side.EXT)).toList();
        var result = run(R5, i, a);
        var actual = new ArrayList<String>();
        for (var m : result.matches())
            actual.add(String.join(",", "MATCH", m.pass().csv(), "", "", String.join("|", m.internalIds()),
                    String.join("|", m.externalIds()), Objects.toString(m.score(), "")));
        for (var b : result.breaks())
            actual.add(String.join(",", "BREAK", b.pass().csv(), b.reason().name(), "",
                    String.join("|", b.internalIds()), String.join("|", b.externalIds()), ""));
        var expected = rows("r5_expected").stream().filter(r -> r[0].equals(id) && !r[3].equals("book"))
                .map(r -> String.join(",", Arrays.copyOfRange(r, 2, 9))).toList();
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }
}
