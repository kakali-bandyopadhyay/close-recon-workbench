package dev.closerecon.core.lots;

import static dev.closerecon.core.lots.ReliefMethod.SPECIFIC_ID;
import static dev.closerecon.core.model.ReasonCode.*;
import static dev.closerecon.core.model.ReconType.R5;
import static dev.closerecon.core.signoff.UsdEffectStatus.*;
import static java.math.BigDecimal.ZERO;
import static java.math.MathContext.DECIMAL128;

import dev.closerecon.core.match.*;
import dev.closerecon.core.model.*;

import java.math.BigDecimal;
import java.util.*;

public final class TaxLotReconciler {
    private TaxLotReconciler() {}

    private static final class Bucket {
        final List<LotRecord> ibor = new ArrayList<>();
        final List<LotRecord> abor = new ArrayList<>();
        final List<ReliefSell> sells = new ArrayList<>();
        final List<Break> differences = new ArrayList<>();
        AborPositionRecord position;
    }

    /** The caller excludes duplicate position keys and buckets with duplicate lot ids. */
    public static TaxLotResult reconcile(TaxLotInput input, MatchContext ctx) {
        var buckets = new TreeMap<BookKey, Bucket>();
        var matchKeys = new HashMap<String, BookKey>();
        for (var lot : input.iborLots()) {
            var key = BookKey.internal(lot.sourceRecord());
            buckets.computeIfAbsent(key, k -> new Bucket()).ibor.add(lot);
            matchKeys.put("I:" + lot.lotId(), key);
        }
        for (var lot : input.aborLots())
            BookKey.external(lot.sourceRecord(), ctx.xref()).ifPresent(key ->
                    buckets.computeIfAbsent(key, k -> new Bucket()).abor.add(lot));
        for (var position : input.aborPositions())
            BookKey.external(position.sourceRecord(), ctx.xref()).ifPresent(key ->
                    buckets.computeIfAbsent(key, k -> new Bucket()).position = position);
        for (var trade : input.trades()) {
            if (!"SELL".equals(trade.side())) continue;
            var feed = trade.sourceRecord();
            buckets.computeIfAbsent(BookKey.internal(feed), k -> new Bucket()).sells.add(
                    new ReliefSell(feed.identity().messageId().toString(), trade.tradeTime(),
                            trade.quantity(), trade.lotRef()));
        }

        // Run across currencies before grouping residuals so pass 4 can see both sides.
        var initial = match(input, ctx, input.iborLots(), input.aborLots());
        var breaks = new ArrayList<BookBreak>();
        for (var b : initial.breaks()) {
            if (b.pass() == PassLabel.NORM || b.pass() == PassLabel.P4) {
                breaks.add(BookBreak.fromMatcher(R5, b));
                continue;
            }
            buckets.get(new BookKey(b.accountId(), b.securityOrRef(), b.ccy())).differences.add(b);
        }
        var warnings = new LinkedHashSet<ReliefWarning>();
        buckets.forEach((key, bucket) -> compare(input, ctx, key, bucket, breaks, warnings));
        var matches = initial.matches().stream()
                .sorted(Comparator.comparing(m -> matchKeys.get(m.internalIds().getFirst()))).toList();
        return new TaxLotResult(matches, breaks, List.copyOf(warnings));
    }

    private static MatchResult match(TaxLotInput input, MatchContext ctx,
                                     List<LotRecord> ibor, List<LotRecord> abor) {
        return new Matcher().match(new MatchInput(R5, input.fundId(), input.asOfDate(),
                open(ibor, Side.INT), open(abor, Side.EXT), List.of()), ctx);
    }

    private static List<MatchRecord> open(List<LotRecord> lots, Side side) {
        return lots.stream().filter(l -> l.remainingQty().signum() > 0)
                .map(l -> MatchRecord.of(l, side)).toList();
    }

    private static void compare(TaxLotInput input, MatchContext ctx, BookKey key, Bucket b,
                                List<BookBreak> breaks, Set<ReliefWarning> warnings) {
        var actual = cost(b.ibor);
        var book = b.position == null ? null : b.position.bookCost();
        var diff = book == null ? null : actual.subtract(book, DECIMAL128);
        var replayCost = replayIfMatched(input, ctx, key, b, warnings);
        if (replayCost.isPresent()) {
            var shift = actual.subtract(replayCost.get(), DECIMAL128);
            breaks.add(bucketBreak(input, key, b, actual, diff, shift));
            return;
        }
        b.differences.forEach(d -> breaks.add(BookBreak.fromMatcher(R5, d)));
        var rules = ctx.rules().books();
        if (diff != null && diff.abs().compareTo(rules.bookCostAbsolute()) > 0
                && diff.abs().compareTo(book.abs().multiply(rules.bookCostRelative(), DECIMAL128)) > 0)
            breaks.add(bucketBreak(input, key, b, actual, diff, null));
    }

    /** Validate specific designations even when the method diagnostic cannot run. */
    private static Optional<BigDecimal> replayIfMatched(
            TaxLotInput input, MatchContext ctx, BookKey key, Bucket b, Set<ReliefWarning> warnings) {
        if (b.sells.isEmpty()) return Optional.empty();
        var im = input.policy().ibor(key.security());
        var am = input.policy().abor(key.security());
        var pre = b.ibor.stream().map(ReliefLot::of).filter(l -> l.quantity().signum() > 0).toList();
        ReliefResult replay = null;
        if (im == SPECIFIC_ID || am == SPECIFIC_ID) {
            replay = LotRelief.relieve(SPECIFIC_ID, input.asOfDate(), pre, b.sells);
            warnings.addAll(replay.warnings());
        }
        if (im == am || b.differences.isEmpty()) return Optional.empty();
        var gap = quantity(b.ibor).subtract(quantity(b.abor)).abs();
        if (gap.compareTo(ctx.rules().forType(R5).quantityAbsolute()) > 0) return Optional.empty();
        if (am != SPECIFIC_ID) {
            replay = LotRelief.relieve(am, input.asOfDate(), pre, b.sells);
            warnings.addAll(replay.warnings());
        }
        if (!replay.shortfall().isEmpty()) return Optional.empty();
        var rebuilt = rebuild(b.ibor, replay);
        if (!match(input, ctx, rebuilt, b.abor).breaks().isEmpty()) return Optional.empty();
        return Optional.of(cost(rebuilt));
    }

    private static List<LotRecord> rebuild(List<LotRecord> lots, ReliefResult replay) {
        var result = new ArrayList<LotRecord>();
        for (var lot : lots) {
            var remaining = replay.remaining().getOrDefault(lot.lotId(), ZERO);
            if (remaining.signum() <= 0) continue;
            result.add(new LotRecord(lot.sourceRecord(), lot.lotId(), lot.openTradeDate(),
                    lot.openTradeTime(), lot.openSeq(), lot.openQty(), lot.unitCost(), remaining,
                    ReliefLot.of(lot).quantity().subtract(remaining), LotStatus.OPEN));
        }
        return result;
    }

    private static BigDecimal quantity(List<LotRecord> lots) {
        return lots.stream().map(LotRecord::remainingQty).reduce(ZERO, BigDecimal::add);
    }

    private static BigDecimal cost(List<LotRecord> lots) {
        return lots.stream().map(l -> l.remainingQty().multiply(l.unitCost(), DECIMAL128))
                .reduce(ZERO, BigDecimal::add);
    }

    private static BookBreak bucketBreak(TaxLotInput input, BookKey key, Bucket b,
                                         BigDecimal actual, BigDecimal diff, BigDecimal shift) {
        boolean mismatch = shift != null;
        var reason = mismatch ? LOT_RELIEF_METHOD_MISMATCH : BOOK_COST_DIFF;
        var replaced = mismatch ? b.differences : List.<Break>of();
        var amount = mismatch ? shift : diff;
        var fx = b.position == null ? null : b.position.fxToUsd();
        var valid = fx != null && fx.signum() > 0;
        var usd = valid ? amount.multiply(fx, DECIMAL128) : null;
        var details = new TreeMap<String, Object>();
        details.put("fx_flag", valid ? null : "FX_INVALID");
        if (mismatch) {
            details.put("ibor_method", input.policy().ibor(key.security()).name());
            details.put("abor_method", input.policy().abor(key.security()).name());
            details.put("cost_basis_shift_local", shift);
            details.put("cost_basis_shift_usd", usd);
            details.put("book_cost_diff_local", diff);
            details.put("book_cost_diff_usd", valid && diff != null ? diff.multiply(fx, DECIMAL128) : null);
        } else {
            details.put("ibor_book_cost_local", actual);
            details.put("abor_book_cost_local", b.position.bookCost());
            details.put("diff_local", diff);
            details.put("ccy", key.ccy());
            details.put("fx_to_usd", fx);
        }
        String hash = BreakKeys.of(R5, input.fundId(), key.account(), key.security(), ReasonFamily.of(reason));
        var core = new Break(mismatch ? PassLabel.P5 : PassLabel.BOOK, reason, List.of(), null,
                replaced.stream().flatMap(d -> d.internalIds().stream()).toList(),
                replaced.stream().flatMap(d -> d.externalIds().stream()).toList(),
                amount, key.account(), key.security(), hash, key.ccy());
        return new BookBreak(core, null, "", usd, valid ? COMPUTED : INPUT_INVALID,
                details, List.of(), replaced.stream().map(Break::breakKey).toList());
    }
}
