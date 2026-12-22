package dev.closerecon.core;

import static dev.closerecon.core.BookFixtures.*;
import static dev.closerecon.core.lots.ReliefMethod.*;
import static java.math.BigDecimal.*;
import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.lots.*;
import dev.closerecon.core.match.*;
import dev.closerecon.core.model.*;
import dev.closerecon.core.valuation.Attribution;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

class BookPropertiesTest {
    private static final long SEED = 20270106;
    private static final int TRIALS = 200;

    private static <T> List<T> shuffle(List<T> values, Random random) {
        var result = new ArrayList<>(values);
        Collections.shuffle(result, random);
        return result;
    }

    private static Instant time(Random random) {
        return random.nextBoolean() ? null : Instant.parse("2026-12-23T10:00:00Z")
                .plusSeconds(random.nextInt(4) * 3600L);
    }

    @Test
    void reliefConservesEachSellAndLotAndHonoursEligibility() {
        var random = new Random(SEED);
        for (int trial = 0; trial < TRIALS; trial++) {
            var lots = new ArrayList<ReliefLot>();
            var sells = new ArrayList<ReliefSell>();
            int count = random.nextInt(1, 12);
            for (int j = 0; j < count; j++)
                lots.add(new ReliefLot("lot" + j, DATE.minusDays(random.nextInt(3)), time(random),
                        j, valueOf(random.nextInt(1, 6)), valueOf(random.nextInt(1, 80))));
            int sellCount = random.nextInt(1, 7);
            for (int j = 0; j < sellCount; j++)
                sells.add(new ReliefSell("sell" + j, time(random), valueOf(random.nextInt(1, 120)),
                        random.nextBoolean() ? "lot" + random.nextInt(count + 1) : null));
            for (var method : ReliefMethod.values()) {
                var result = LotRelief.relieve(method, DATE, lots, sells);
                assertThat(LotRelief.relieve(method, DATE, shuffle(lots, random), shuffle(sells, random)))
                        .isEqualTo(result);
                var used = new HashMap<String, BigDecimal>();
                var filled = new HashMap<String, BigDecimal>();
                for (var allocation : result.allocations()) {
                    var lot = lots.get(Integer.parseInt(allocation.lotId().substring(3)));
                    var sell = sells.get(Integer.parseInt(allocation.messageId().substring(4)));
                    if (method == SPECIFIC_ID) assertThat(lot.lotId()).isEqualTo(sell.lotRef());
                    if (lot.openTradeDate().equals(DATE)) {
                        assertThat(sell.tradeTime()).isNotNull();
                        assertThat(lot.openTradeTime()).isNotNull().isBefore(sell.tradeTime());
                    }
                    assertThat(allocation.quantity()).isPositive();
                    used.merge(lot.lotId(), allocation.quantity(), BigDecimal::add);
                    filled.merge(sell.messageId(), allocation.quantity(), BigDecimal::add);
                }
                for (var sell : sells)
                    assertThat(filled.getOrDefault(sell.messageId(), ZERO)
                            .add(result.shortfall().getOrDefault(sell.messageId(), ZERO)))
                            .isEqualByComparingTo(sell.quantity());
                for (var lot : lots) {
                    var remaining = result.remaining().get(lot.lotId());
                    assertThat(remaining).isNotNegative();
                    assertThat(remaining.add(used.getOrDefault(lot.lotId(), ZERO)))
                            .isEqualByComparingTo(lot.quantity());
                }
            }
            var equalCost = lots.stream().map(l -> new ReliefLot(l.lotId(), l.openTradeDate(),
                    l.openTradeTime(), l.openSeq(), ONE, l.quantity())).toList();
            assertThat(LotRelief.relieve(FIFO, DATE, equalCost, sells))
                    .isEqualTo(LotRelief.relieve(HIFO, DATE, equalCost, sells));
        }
    }

    @Test
    void marketValueDifferenceIsTheSumOfUnroundedEffects() {
        var random = new Random(SEED);
        for (int trial = 0; trial < TRIALS; trial++) {
            var qi = valueOf(random.nextInt(-100000, 100000), 2);
            var qa = valueOf(random.nextInt(-100000, 100000), 2);
            var pi = valueOf(random.nextInt(1, 100000), 3);
            var pa = valueOf(random.nextInt(1, 100000), 3);
            var fi = valueOf(random.nextInt(1, 20000), 4);
            var fa = valueOf(random.nextInt(1, 20000), 4);
            var b = Attribution.bridge(new BookKey("ACC", "S", "EUR"), qi, qa, pi, pa, fi, fa,
                    false, false, false);
            var delta = qi.multiply(pi).multiply(fi).subtract(qa.multiply(pa).multiply(fa));
            assertThat(b.qtyEffectUsd().add(b.priceEffectUsd()).add(b.fxEffectUsd()))
                    .isEqualByComparingTo(delta);
            assertThat(b.mvIborUsd().subtract(b.mvAborUsd())).isEqualByComparingTo(delta);
            assertThat(b.unattributedUsd()).isEqualByComparingTo(delta);
        }
    }

    private static List<LotRecord> lots(Random random, boolean internal) {
        var result = new ArrayList<LotRecord>();
        int count = random.nextInt(1, 11);
        for (int j = 0; j < count; j++) {
            var account = "ACC-" + random.nextInt(2);
            var feed = feed("id" + j, internal ? SourceId.INT_IBOR : SourceId.ABOR, account,
                    internal ? "ZZ0000000016" : "AB-0001", "USD", DATE);
            var qty = valueOf(10L * random.nextInt(1, 6));
            result.add(new LotRecord(feed, "L" + j, DATE.minusDays(1), null, j, qty,
                    valueOf(random.nextInt(10, 12)), qty, ZERO, LotStatus.OPEN));
        }
        return result;
    }

    @Test
    void everyOpenLotAppearsOnceRegardlessOfInputOrder() throws IOException {
        var ctx = context();
        var random = new Random(SEED);
        var policy = new ReliefPolicy(FIFO, HIFO, Map.of(), Map.of());
        for (int trial = 0; trial < TRIALS; trial++) {
            var i = lots(random, true);
            var a = lots(random, false);
            var positions = List.of(new AborPositionRecord(a.getFirst().sourceRecord(),
                    ONE, ZERO, ONE, null, null, ONE, null, null));
            var result = TaxLotReconciler.reconcile(
                    new TaxLotInput(FUND, DATE, i, a, positions, List.of(), policy), ctx);
            var shuffled = new TaxLotInput(FUND, DATE, shuffle(i, random), shuffle(a, random),
                    positions, List.of(), policy);
            assertThat(TaxLotReconciler.reconcile(shuffled, ctx)).isEqualTo(result);
            var actual = new ArrayList<String>();
            for (var m : result.matches()) {
                actual.addAll(m.internalIds());
                actual.addAll(m.externalIds());
            }
            for (var b : result.breaks()) {
                if (b.core().reason() == ReasonCode.BOOK_COST_DIFF) continue;
                actual.addAll(b.core().internalIds());
                actual.addAll(b.core().externalIds());
            }
            var expected = new ArrayList<String>();
            i.forEach(l -> expected.add("I:" + l.lotId()));
            a.forEach(l -> expected.add("A:" + l.lotId()));
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        }
    }
}
