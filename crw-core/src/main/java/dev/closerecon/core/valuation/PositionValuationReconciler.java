package dev.closerecon.core.valuation;

import static dev.closerecon.core.model.ReasonCode.*;
import static dev.closerecon.core.model.ReconType.R4;
import static dev.closerecon.core.signoff.UsdEffectStatus.*;
import static java.math.BigDecimal.ZERO;
import static java.math.MathContext.DECIMAL128;

import dev.closerecon.core.match.*;
import dev.closerecon.core.model.*;

import java.math.BigDecimal;
import java.util.*;

public final class PositionValuationReconciler {
    private PositionValuationReconciler() {}

    /** The caller excludes duplicate position and valuation keys before reconciliation. */
    public static PositionValuationResult reconcile(PositionValuationInput input, MatchContext ctx) {
        var internal = input.positions().stream().map(p -> MatchRecord.of(p, Side.INT)).toList();
        var external = input.aborPositions().stream().map(MatchRecord::of).toList();
        var result = new Matcher().match(new MatchInput(R4, input.fundId(), input.asOfDate(),
                internal, external, List.of()), ctx);
        var positions = new HashMap<String, PositionRecord>();
        for (var p : input.positions()) positions.put(id(p.sourceRecord()), p);
        var abor = new HashMap<String, AborPositionRecord>();
        for (var p : input.aborPositions()) abor.put(id(p.sourceRecord()), p);
        var valuations = new HashMap<BookKey, IborValuationRecord>();
        for (var v : input.iborValuations()) valuations.put(BookKey.internal(v.sourceRecord()), v);
        var late = new HashMap<BookKey, List<TradeRecord>>();
        for (var trade : input.trades()) {
            var feed = trade.sourceRecord();
            if (feed.source() == SourceId.INT_TRD && trade.tradeTime() != null
                    && trade.tradeTime().isAfter(input.aborTradeCutoff()))
                late.computeIfAbsent(BookKey.internal(feed), k -> new ArrayList<>()).add(trade);
        }
        var matches = new ArrayList<Match>();
        var breaks = new ArrayList<BookBreak>();
        var bridges = new ArrayList<ValuationBridge>();
        for (var b : result.breaks()) breaks.add(BookBreak.fromMatcher(R4, b));
        var pairs = new TreeMap<BookKey, Match>();
        for (var m : result.matches()) {
            var position = positions.get(m.internalIds().getFirst());
            pairs.put(BookKey.internal(position.sourceRecord()), m);
        }
        pairs.forEach((key, match) -> {
            var qty = positions.get(match.internalIds().getFirst()).quantity();
            var pair = new Pair(input, ctx.rules(), key, match, qty, valuations.get(key),
                    abor.get(match.externalIds().getFirst()));
            int before = breaks.size();
            bridges.add(pair.compare(late.getOrDefault(key, List.of()), breaks));
            if (breaks.size() == before) matches.add(match);
        });
        return new PositionValuationResult(matches, breaks, bridges);
    }

    private static String id(FeedRecord record) {
        return record.identity().messageId().toString();
    }

    private record Pair(PositionValuationInput input, MatchRules rules, BookKey key, Match match,
                        BigDecimal quantity, IborValuationRecord ibor, AborPositionRecord abor) {
        ValuationBridge compare(List<TradeRecord> late, List<BookBreak> breaks) {
            var pi = ibor == null ? null : ibor.price();
            var fi = ibor == null ? null : ibor.fxToUsd();
            var pa = abor.price();
            var fa = abor.fxToUsd();
            var delta = quantity.subtract(abor.quantity(), DECIMAL128);
            var tolerance = rules.forType(R4);
            boolean qtyBreak = delta.abs().compareTo(tolerance.quantityAbsolute()) > 0;
            if (qtyBreak) breaks.add(quantityBreak(late, delta));
            compareAccrual(breaks);

            var invalid = new ArrayList<Map<String, Object>>();
            check(invalid, "ABOR", "fx_to_usd", fa);
            check(invalid, "ABOR", "price", pa);
            check(invalid, "IBOR", "fx_to_usd", fi);
            check(invalid, "IBOR", "price", pi);
            if (!invalid.isEmpty()) {
                breaks.add(component(VALUATION_INPUT_INVALID, null, null,
                        Map.of("invalid_inputs", List.copyOf(invalid)), List.of()));
                return new ValuationBridge(key.account(), key.security(), key.ccy(), false,
                        null, null, null, null, null, null);
            }
            boolean priceBreak = exceeds(pa, pi, tolerance.priceBasisPoints());
            boolean fxBreak = exceeds(fa, fi, rules.books().fxBasisPoints());
            var bridge = Attribution.bridge(key, quantity, abor.quantity(), pi, pa, fi, fa,
                    qtyBreak, priceBreak, fxBreak);
            if (priceBreak) {
                var details = new TreeMap<String, Object>();
                details.put("price_ibor", pi);
                details.put("price_abor", pa);
                details.put("price_source_ibor", ibor.priceSource());
                details.put("price_source_abor", abor.priceSource());
                details.put("price_time_ibor", Objects.toString(ibor.priceTime(), null));
                details.put("price_time_abor", Objects.toString(abor.priceTime(), null));
                breaks.add(component(PRICE_DIFF, null, bridge.priceEffectUsd(), details, List.of()));
            }
            if (fxBreak)
                breaks.add(component(FX_RATE_DIFF, null, bridge.fxEffectUsd(),
                        Map.of("fx_ibor", fi, "fx_abor", fa), List.of()));
            return bridge;
        }

        private BookBreak quantityBreak(List<TradeRecord> late, BigDecimal delta) {
            var net = late.stream().map(t -> switch (t.side()) {
                case "BUY" -> t.quantity();
                case "SELL" -> t.quantity().negate();
                default -> throw new IllegalArgumentException("Unknown trade side " + t.side());
            }).reduce(ZERO, BigDecimal::add);
            boolean explained = delta.subtract(net).abs().compareTo(rules.forType(R4).quantityAbsolute()) <= 0;
            var effect = valid(abor.price()) && valid(abor.fxToUsd())
                    ? Attribution.quantityEffect(delta, abor.price(), abor.fxToUsd()) : null;
            return component(explained ? TIMING_EXPLAINED : QTY_DIFF, delta, effect,
                    Map.of("qty_ibor", quantity, "qty_abor", abor.quantity(), "post_cutoff_qty", net),
                    explained ? late.stream().map(t -> id(t.sourceRecord())).toList() : List.of());
        }

        private void compareAccrual(List<BookBreak> breaks) {
            var ai = ibor == null ? null : ibor.accruedInterest();
            var aa = abor.accruedInterest();
            if (ai == null && aa == null) return;
            var delta = Objects.requireNonNullElse(ai, ZERO)
                    .subtract(Objects.requireNonNullElse(aa, ZERO), DECIMAL128);
            var tolerance = rules.books().accrualAbsolute();
            if (delta.abs().compareTo(tolerance) <= 0) return;
            var basis = ibor == null ? null : ibor.dayCount();
            var terms = input.securityTerms().get(key.security());
            BigDecimal recomputed = null;
            if (terms != null && basis != null && !basis.equals(abor.dayCount()))
                recomputed = DayCount.parse(abor.dayCount())
                        .map(dc -> AccruedInterest.of(terms, quantity, dc, input.asOfDate())).orElse(null);
            boolean explained = recomputed != null && aa != null
                    && recomputed.subtract(aa).abs().compareTo(tolerance) <= 0;
            var details = new TreeMap<String, Object>();
            details.put("ai_ibor", ai);
            details.put("ai_abor", aa);
            details.put("day_count_ibor", basis);
            details.put("day_count_abor", abor.dayCount());
            details.put("day_count_tag", explained ? "DAY_COUNT_CONVENTION" : null);
            details.put("ai_ibor_recomputed", recomputed);
            var usd = valid(abor.fxToUsd()) ? delta.multiply(abor.fxToUsd(), DECIMAL128) : null;
            breaks.add(component(ACCRUAL_DIFF, null, usd, details, List.of()));
        }

        private BookBreak component(ReasonCode reason, BigDecimal signed, BigDecimal usd,
                                    Map<String, Object> details, List<String> ids) {
            var family = ReasonFamily.of(R4, reason);
            var hash = BreakKeys.of(R4, input.fundId(), key.account(), key.security(), family);
            var core = new Break(PassLabel.COMPONENT, reason, List.of(), null,
                    match.internalIds(), match.externalIds(), signed, key.account(),
                    key.security(), hash, key.ccy());
            var status = reason == VALUATION_INPUT_INVALID ? NOT_APPLICABLE
                    : usd == null ? INPUT_INVALID : COMPUTED;
            return new BookBreak(core, family.name(), "", usd, status, details, ids, List.of());
        }
    }

    private static boolean exceeds(BigDecimal abor, BigDecimal ibor, BigDecimal basisPoints) {
        return ibor.subtract(abor).abs().movePointRight(4)
                .compareTo(abor.multiply(basisPoints, DECIMAL128)) > 0;
    }

    private static boolean valid(BigDecimal value) {
        return value != null && value.signum() > 0;
    }

    private static void check(List<Map<String, Object>> invalid, String book, String field, BigDecimal value) {
        if (valid(value)) return;
        var item = new TreeMap<String, Object>();
        item.put("book", book);
        item.put("field", field);
        item.put("value", value);
        invalid.add(Collections.unmodifiableMap(item));
    }
}
