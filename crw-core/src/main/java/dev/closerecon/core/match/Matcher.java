package dev.closerecon.core.match;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;

import java.math.*;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Deterministic, pure reconciliation pipeline. */
public final class Matcher {
    private static final MathContext MC = MathContext.DECIMAL128;
    private static final BigDecimal ZERO = BigDecimal.ZERO;
    private static final List<PassLabel> PASS_ORDER =
            List.of(
                    PassLabel.NORM,
                    PassLabel.P1,
                    PassLabel.P2,
                    PassLabel.P3,
                    PassLabel.P2B,
                    PassLabel.P4);

    public List<PassLabel> passOrder() {
        return PASS_ORDER;
    }

    public MatchResult match(MatchInput input, MatchContext ctx) {
        var type = input.type();
        var tol = ctx.rules().forType(type);
        var ints = new LinkedHashSet<>(sorted(input.internal()));
        var exts = new LinkedHashSet<MatchRecord>();
        var matches = new ArrayList<Match>();
        var breaks = new ArrayList<Break>();
        // Normalize external identifiers and quarantine unmapped securities.
        for (MatchRecord raw : sorted(input.external())) {
            MatchRecord r = raw;
            if (raw.securityId() != null && !raw.securityId().isBlank()) {
                var resolved = ctx.xref().resolve(raw.sourceId(), raw.securityId());
                if (resolved.isEmpty()) {
                    breaks.add(
                            makeBreak(
                                    input,
                                    PassLabel.NORM,
                                    ReasonCode.SECURITY_ID_UNMAPPED,
                                    List.of(),
                                    List.of(raw),
                                    null,
                                    false,
                                    raw.securityId()));
                    continue;
                }
                r = withSecurity(raw, resolved.get());
            }
            exts.add(r);
        }
        // Identical business rows from a source keep the lowest record id.
        var seen = new HashSet<String>();
        var uniqueExt = new LinkedHashSet<MatchRecord>();
        for (var r : exts) {
            String fingerprint = r.sourceId() + "|" + businessFingerprint(r);
            if (seen.add(fingerprint)) uniqueExt.add(r);
            else
                breaks.add(
                        makeBreak(
                                input,
                                PassLabel.NORM,
                                ReasonCode.DUPLICATE_EXTERNAL,
                                List.of(),
                                List.of(r),
                                null,
                                false,
                                securityOrRef(type, r)));
        }
        exts = uniqueExt;

        p1(input, ints, exts, matches, tol);
        p2(input, ints, exts, matches, ctx);
        if (type == ReconType.R2B || type == ReconType.R3 || type == ReconType.R5)
            p3(input, ints, exts, matches, breaks, ctx);
        var normalizedInternal = List.copyOf(ints);
        var normalizedExternal = List.copyOf(exts);
        p2b(input, ints, exts, matches, breaks, ctx);
        p4(input, matches, breaks, normalizedInternal, normalizedExternal, ctx);
        return new MatchResult(matches, breaks);
    }

    private static void p1(
            MatchInput in,
            Set<MatchRecord> ints,
            Set<MatchRecord> exts,
            List<Match> out,
            ToleranceRules tol) {
        var ig =
                ints.stream()
                        .collect(
                                Collectors.groupingBy(
                                        r ->
                                                key(
                                                        bucket(in.type(), r)
                                                                + "|"
                                                                + exactTuple(in.type(), r)),
                                        TreeMap::new,
                                        Collectors.toList()));
        var eg =
                exts.stream()
                        .collect(
                                Collectors.groupingBy(
                                        r ->
                                                key(
                                                        bucket(in.type(), r)
                                                                + "|"
                                                                + exactTuple(in.type(), r)),
                                        TreeMap::new,
                                        Collectors.toList()));
        for (String k : ig.keySet()) {
            var is = ig.get(k);
            var es = eg.get(k);
            if (es == null) continue;
            is.sort(Comparator.comparing(MatchRecord::recordId));
            es.sort(Comparator.comparing(MatchRecord::recordId));
            int n = Math.min(is.size(), es.size());
            for (int i = 0; i < n; i++) {
                var a = is.get(i);
                var b = es.get(i);
                out.add(
                        new Match(
                                PassLabel.P1,
                                List.of(a.recordId()),
                                List.of(b.recordId()),
                                null,
                                warnings(in.type(), a, b, tol)));
                ints.remove(a);
                exts.remove(b);
            }
        }
    }

    private static String exactTuple(ReconType t, MatchRecord r) {
        return switch (t) {
            case R1 -> val(r.quantity());
            case R5 -> join(val(r.quantity()), val(r.price()));
            case R4 -> "";
            case R3 ->
                    val(r.quantity())
                            + "|"
                            + val(r.price())
                            + "|"
                            + val(r.amount())
                            + "|"
                            + date(r.settleDate());
            case R2B -> val(r.amount()) + "|" + date(r.valueDate()) + "|" + r.movementType();
            case R2A -> val(r.closingBalance());
        };
    }

    private static String bucket(ReconType t, MatchRecord r) {
        return switch (t) {
            case R5 -> join(r.accountId(), r.securityId(), r.ccy(), date(r.tradeDate()));
            case R1, R4 -> join(r.accountId(), r.securityId(), r.ccy());
            case R3 ->
                    join(
                            r.accountId(),
                            r.securityId(),
                            r.ccy(),
                            r.tradeSide(),
                            date(r.tradeDate()));
            case R2B -> join(r.accountId(), r.ccy(), r.movementType());
            case R2A -> join(r.accountId(), r.ccy());
        };
    }

    private static String join(String... s) {
        return String.join("|", Arrays.stream(s).map(v -> v == null ? "" : v).toList());
    }

    private record Pair(MatchRecord i, MatchRecord e, BigDecimal score) {}

    private static void p2(
            MatchInput in,
            Set<MatchRecord> ints,
            Set<MatchRecord> exts,
            List<Match> out,
            MatchContext ctx) {
        var tol = ctx.rules().forType(in.type());
        var pairs = new ArrayList<Pair>();
        var extsByBucket =
                exts.stream()
                        .collect(
                                Collectors.groupingBy(record -> bucket(in.type(), record)));
        for (var i : ints)
            for (var e : extsByBucket.getOrDefault(bucket(in.type(), i), List.of())) {
                BigDecimal s = score(in.type(), i, e, tol, ctx.calendar());
                if (s != null) pairs.add(new Pair(i, e, s));
            }
        pairs.sort(
                Comparator.comparing(Pair::score)
                        .thenComparing(p -> p.i.recordId())
                        .thenComparing(p -> p.e.recordId()));
        for (var p : pairs)
            if (ints.contains(p.i) && exts.contains(p.e)) {
                out.add(
                        new Match(
                                PassLabel.P2,
                                List.of(p.i.recordId()),
                                List.of(p.e.recordId()),
                                p.score.setScale(6, RoundingMode.HALF_UP),
                                warnings(in.type(), p.i, p.e, tol)));
                ints.remove(p.i);
                exts.remove(p.e);
            }
    }

    private static BigDecimal score(
            ReconType t, MatchRecord i, MatchRecord e, ToleranceRules r, BusinessCalendar cal) {
        BigDecimal score = ZERO;
        if (t == ReconType.R4) return null;
        if (t == ReconType.R5) {
            if (!within(i.quantity(), e.quantity(), r.quantityAbsolute())
                    || !within(i.price(), e.price(), r.priceBasisPoints(), true)) return null;
            return ratio(diff(i.quantity(), e.quantity()), r.quantityAbsolute())
                    .add(ratio(bps(i.price(), e.price()), r.priceBasisPoints()), MC);
        }
        if (t == ReconType.R1) {
            if (!within(i.quantity(), e.quantity(), r.quantityAbsolute())) return null;
            score = score.add(ratio(diff(i.quantity(), e.quantity()), r.quantityAbsolute()));
        } else if (t == ReconType.R3) {
            if (!eq(i.ccy(), e.ccy()) || !eq(i.tradeSide(), e.tradeSide())) return null;
            if (!within(i.quantity(), e.quantity(), r.quantityAbsolute())
                    || !within(i.price(), e.price(), r.priceBasisPoints(), true)
                    || !within(i.amount(), e.amount(), amountTol(r, i.amount()))) return null;
            long days = days(i.settleDate(), e.settleDate(), cal);
            if (Math.abs(days) > r.dateBusinessDays()) return null;
            score =
                    ratio(diff(i.quantity(), e.quantity()), r.quantityAbsolute())
                            .add(ratio(bps(i.price(), e.price()), r.priceBasisPoints()))
                            .add(ratio(diff(i.amount(), e.amount()), amountTol(r, i.amount())))
                            .add(
                                    ratio(
                                            BigDecimal.valueOf(Math.abs(days)),
                                            BigDecimal.valueOf(r.dateBusinessDays())));
        } else if (t == ReconType.R2B) {
            if (!eq(i.movementType(), e.movementType())) return null;
            if (!within(i.amount(), e.amount(), amountTol(r, i.amount()))) return null;
            long days = days(i.valueDate(), e.valueDate(), cal);
            if (Math.abs(days) > r.dateBusinessDays()) return null;
            score =
                    ratio(diff(i.amount(), e.amount()), amountTol(r, i.amount()))
                            .add(
                                    ratio(
                                            BigDecimal.valueOf(Math.abs(days)),
                                            BigDecimal.valueOf(r.dateBusinessDays())));
        } else {
            if (!within(i.closingBalance(), e.closingBalance(), amountTol(r, i.closingBalance())))
                return null;
            score =
                    ratio(
                            diff(i.closingBalance(), e.closingBalance()),
                            amountTol(r, i.closingBalance()));
        }
        return score;
    }

    private static void p3(
            MatchInput input,
            Set<MatchRecord> internal,
            Set<MatchRecord> external,
            List<Match> matches,
            List<Break> breaks,
            MatchContext context) {
        boolean targetInternal = true;
        for (int round = 0; round < 2; round++) {
            var targets = sorted(targetInternal ? internal : external);
            var other = targetInternal ? external : internal;
            var otherByBucket =
                    other.stream()
                            .collect(
                                    Collectors.groupingBy(
                                            record -> bucket(input.type(), record)));
            for (var target : targets) {
                final boolean targetIsInternal = targetInternal;
                var targetSide = targetInternal ? internal : external;
                if (!targetSide.contains(target)) continue;
                var candidates =
                        otherByBucket
                                .getOrDefault(bucket(input.type(), target), List.of())
                                .stream()
                                .filter(other::contains)
                                .filter(
                                        candidate ->
                                                candidate(input.type(), target, candidate, context))
                                .sorted(Comparator.comparing(MatchRecord::recordId))
                                .toList();
                if (candidates.size() < 2) continue;
                if (candidates.size() > 8) {
                    breaks.add(
                            manyBreak(
                                    input, ReasonCode.MANY_TO_ONE_UNRESOLVED, target, candidates));
                    targetSide.remove(target);
                    other.removeAll(candidates);
                    continue;
                }
                var qualifying = new ArrayList<List<MatchRecord>>();
                var residuals = new HashMap<List<MatchRecord>, BigDecimal>();
                for (int size = 2; size <= 4; size++) {
                    combinations(
                            candidates,
                            size,
                            0,
                            new ArrayList<>(),
                            subset -> {
                                BigDecimal quantity =
                                        subset.stream()
                                                .map(MatchRecord::quantity)
                                                .filter(Objects::nonNull)
                                                .reduce(ZERO, (sum, value) -> sum.add(value, MC));
                                BigDecimal amount =
                                        subset.stream()
                                                .map(MatchRecord::amount)
                                                .filter(Objects::nonNull)
                                                .reduce(ZERO, (sum, value) -> sum.add(value, MC));
                                BigDecimal targetQuantity = target.quantity();
                                BigDecimal targetAmount = target.amount();
                                BigDecimal quantityResidual =
                                        targetQuantity == null
                                                ? ZERO
                                                : quantity.subtract(targetQuantity, MC).abs();
                                BigDecimal amountResidual =
                                        targetAmount == null
                                                ? ZERO
                                                : amount.subtract(targetAmount, MC).abs();
                                BigDecimal internalAmount =
                                        targetIsInternal ? targetAmount : amount;
                                BigDecimal amountTolerance =
                                        effectiveAmount(
                                                context.rules().forType(input.type()),
                                                internalAmount,
                                                targetIsInternal ? amount : targetAmount);
                                var rules = context.rules().forType(input.type());
                                boolean quantityOk = quantityResidual.compareTo(rules.quantityAbsolute()) <= 0;
                                boolean amountOk = amountResidual.compareTo(amountTolerance) <= 0;
                                boolean qualifies = switch (input.type()) {
                                    case R5 -> quantityOk;
                                    case R3 -> quantityOk && amountOk;
                                    case R2B -> amountOk;
                                    default -> throw new IllegalStateException("Unexpected pass 3 type");
                                };
                                if (qualifies) {
                                    var immutableSubset = List.copyOf(subset);
                                    qualifying.add(immutableSubset);
                                    residuals.put(immutableSubset, input.type() == ReconType.R5
                                            ? quantityResidual : amountResidual);
                                }
                            });
                }
                if (qualifying.isEmpty()) continue;
                qualifying.sort(
                        Comparator.<List<MatchRecord>>comparingInt(List::size)
                                .thenComparing(residuals::get));
                int minimumSize = qualifying.get(0).size();
                BigDecimal minimumResidual = residuals.get(qualifying.get(0));
                var tied =
                        qualifying.stream()
                                .filter(
                                        subset ->
                                                subset.size() == minimumSize
                                                        && residuals
                                                                        .get(subset)
                                                                        .compareTo(minimumResidual)
                                                                == 0)
                                .toList();
                if (tied.size() > 1) {
                    var union = new TreeMap<String, MatchRecord>();
                    tied.forEach(
                            subset ->
                                    subset.forEach(record -> union.put(record.recordId(), record)));
                    breaks.add(
                            manyBreak(
                                    input,
                                    ReasonCode.MANY_TO_ONE_AMBIGUOUS,
                                    target,
                                    new ArrayList<>(union.values())));
                } else {
                    var subset = tied.get(0);
                    var allRecords = new ArrayList<>(subset);
                    allRecords.add(target);
                    matches.add(
                            new Match(
                                    PassLabel.P3,
                                    ids(allRecords, Side.INT),
                                    ids(allRecords, Side.EXT),
                                    null,
                                    Set.of()));
                }
                targetSide.remove(target);
                other.removeAll(tied.stream().flatMap(Collection::stream).distinct().toList());
            }
            targetInternal = false;
        }
    }

    private static boolean candidate(
            ReconType type, MatchRecord target, MatchRecord record, MatchContext context) {
        if (!eq(target.accountId(), record.accountId()) || !eq(target.ccy(), record.ccy()))
            return false;
        if (type == ReconType.R5) {
            var ibor = target.side() == Side.INT ? target : record;
            var abor = target.side() == Side.INT ? record : target;
            return within(ibor.price(), abor.price(), context.rules().forType(type).priceBasisPoints(), true);
        }
        if (type == ReconType.R3
                && (!eq(target.securityId(), record.securityId())
                        || !eq(target.tradeSide(), record.tradeSide())
                        || !eq(target.tradeDate(), record.tradeDate()))) return false;
        if (type == ReconType.R2B && !eq(target.movementType(), record.movementType()))
            return false;
        LocalDate targetDate = type == ReconType.R3 ? target.settleDate() : target.valueDate();
        LocalDate candidateDate = type == ReconType.R3 ? record.settleDate() : record.valueDate();
        return targetDate == null
                || candidateDate == null
                || Math.abs(days(targetDate, candidateDate, context.calendar()))
                        <= context.rules().forType(type).dateBusinessDays();
    }

    private interface SubsetConsumer {
        void accept(List<MatchRecord> subset);
    }

    private static void combinations(
            List<MatchRecord> records,
            int size,
            int start,
            List<MatchRecord> current,
            SubsetConsumer consumer) {
        if (current.size() == size) {
            consumer.accept(current);
            return;
        }
        for (int index = start; index <= records.size() - (size - current.size()); index++) {
            current.add(records.get(index));
            combinations(records, size, index + 1, current, consumer);
            current.remove(current.size() - 1);
        }
    }

    private static Break manyBreak(
            MatchInput input, ReasonCode reason, MatchRecord target, List<MatchRecord> subset) {
        var all = new ArrayList<>(subset);
        all.add(target);
        String keyValue = securityOrRef(input.type(), target);
        var internal = all.stream().filter(record -> record.side() == Side.INT).toList();
        var external = all.stream().filter(record -> record.side() == Side.EXT).toList();
        return makeBreak(input, PassLabel.P3, reason, internal, external, null, false, keyValue);
    }

    private static void p2b(
            MatchInput input,
            Set<MatchRecord> internal,
            Set<MatchRecord> external,
            List<Match> matches,
            List<Break> breaks,
            MatchContext context) {
        if (input.type() == ReconType.R2A) {
            explainR2a(input, internal, external, breaks, context);
        }

        var internalByKey =
                internal.stream()
                        .collect(
                                Collectors.groupingBy(
                                        record -> diffBucket(input.type(), record)));
        var externalByKey =
                external.stream()
                        .collect(
                                Collectors.groupingBy(
                                        record -> diffBucket(input.type(), record)));
        var keys = new TreeSet<String>();
        keys.addAll(internalByKey.keySet());
        keys.addAll(externalByKey.keySet());
        for (String key : keys) {
            var internalBucket =
                    internalByKey.getOrDefault(key, List.of()).stream()
                            .sorted(Comparator.comparing(MatchRecord::recordId))
                            .toList();
            var externalBucket =
                    externalByKey.getOrDefault(key, List.of()).stream()
                            .sorted(Comparator.comparing(MatchRecord::recordId))
                            .toList();
            int pairCount = Math.min(internalBucket.size(), externalBucket.size());
            for (int index = 0; index < pairCount; index++) {
                var i = internalBucket.get(index);
                var e = externalBucket.get(index);
                var failedFields = failures(input.type(), i, e, context);
                if (failedFields.isEmpty()) {
                    throw new IllegalStateException(
                            "P2B paired records without an out-of-tolerance difference");
                }
                ReasonCode primary = failedFields.get(0);
                List<ReasonCode> secondary =
                        failedFields.size() < 2
                                ? List.of()
                                : failedFields.subList(1, failedFields.size());
                BigDecimal signedDiff = signed(input.type(), i, e);
                String securityOrRef = securityOrRef(input.type(), i);
                String breakKey =
                        BreakKeys.of(
                                input.type(),
                                input.fundId(),
                                i.accountId(),
                                securityOrRef,
                                ReasonFamily.of(input.type(), primary),
                                BreakKeys.detailIdentity(input.type(),
                                        List.of(i.recordId()), List.of(e.recordId())));
                breaks.add(
                        new Break(
                                PassLabel.P2B,
                                primary,
                                secondary,
                                null,
                                List.of(i.recordId()),
                                List.of(e.recordId()),
                                signedDiff,
                                i.accountId(),
                                securityOrRef,
                                breakKey,
                                i.ccy()));
                internal.remove(i);
                external.remove(e);
            }
        }
        for (var record : sorted(internal)) {
            breaks.add(
                    makeBreak(
                            input,
                            PassLabel.P2B,
                            ReasonCode.MISSING_EXTERNAL,
                            List.of(record),
                            List.of(),
                            signed(input.type(), record, null),
                            false,
                            securityOrRef(input.type(), record)));
        }
        for (var record : sorted(external)) {
            breaks.add(
                    makeBreak(
                            input,
                            PassLabel.P2B,
                            ReasonCode.MISSING_INTERNAL,
                            List.of(),
                            List.of(record),
                            signed(input.type(), null, record),
                            false,
                            securityOrRef(input.type(), record)));
        }
    }

    private static void explainR2a(
            MatchInput input,
            Set<MatchRecord> internal,
            Set<MatchRecord> external,
            List<Break> breaks,
            MatchContext context) {
        var bucketKeys = new TreeSet<String>();
        internal.forEach(record -> bucketKeys.add(bucket(input.type(), record)));
        external.forEach(record -> bucketKeys.add(bucket(input.type(), record)));
        for (String key : bucketKeys) {
            var internalBucket =
                    internal.stream()
                            .filter(record -> bucket(input.type(), record).equals(key))
                            .toList();
            var externalBucket =
                    external.stream()
                            .filter(record -> bucket(input.type(), record).equals(key))
                            .toList();
            if (internalBucket.size() != 1 || externalBucket.size() != 1) continue;
            var i = internalBucket.get(0);
            var e = externalBucket.get(0);
            BigDecimal internalBalance = i.closingBalance() == null ? ZERO : i.closingBalance();
            BigDecimal externalBalance = e.closingBalance() == null ? ZERO : e.closingBalance();
            BigDecimal balanceDiff = internalBalance.subtract(externalBalance, MC);
            BigDecimal linkedBreaks =
                    input.r2bBreaks().stream()
                            .filter(br -> Objects.equals(br.accountId(), i.accountId()))
                            .filter(br -> Objects.equals(br.ccy(), i.ccy()))
                            .map(br -> br.signedDiff() == null ? ZERO : br.signedDiff())
                            .reduce(ZERO, (sum, diff) -> sum.add(diff, MC));
            BigDecimal tolerance =
                    amountTol(context.rules().forType(input.type()), i.closingBalance());
            boolean explained =
                    balanceDiff.subtract(linkedBreaks, MC).abs().compareTo(tolerance) <= 0;
            breaks.add(
                    makeBreak(
                            input,
                            PassLabel.P2B,
                            ReasonCode.BALANCE_DIFF,
                            List.of(i),
                            List.of(e),
                            balanceDiff.setScale(2, RoundingMode.HALF_UP),
                            explained,
                            i.ccy()));
            internal.remove(i);
            external.remove(e);
        }
    }

    private static String diffBucket(ReconType type, MatchRecord record) {
        return type == ReconType.R2B
                ? bucket(type, record) + "|" + record.ref() + "|" + record.movementType()
                : bucket(type, record);
    }

    private static List<ReasonCode> failures(
            ReconType type, MatchRecord internal, MatchRecord external, MatchContext context) {
        var tolerance = context.rules().forType(type);
        var failures = new ArrayList<ReasonCode>();
        if (type == ReconType.R4) return List.of();
        if (type == ReconType.R1 || type == ReconType.R5) {
            if (!within(internal.quantity(), external.quantity(), tolerance.quantityAbsolute()))
                failures.add(ReasonCode.QTY_DIFF);
            if (type == ReconType.R5
                    && !within(internal.price(), external.price(), tolerance.priceBasisPoints(), true))
                failures.add(ReasonCode.LOT_COST_DIFF);
        } else if (type == ReconType.R3) {
            if (!within(internal.quantity(), external.quantity(), tolerance.quantityAbsolute()))
                failures.add(ReasonCode.QTY_DIFF);
            if (!within(internal.price(), external.price(), tolerance.priceBasisPoints(), true))
                failures.add(ReasonCode.PRICE_DIFF);
            if (!within(
                    internal.amount(), external.amount(), amountTol(tolerance, internal.amount())))
                failures.add(ReasonCode.AMOUNT_DIFF);
            if (Math.abs(days(internal.settleDate(), external.settleDate(), context.calendar()))
                    > tolerance.dateBusinessDays()) failures.add(ReasonCode.SETTLE_DATE_DIFF);
        } else if (type == ReconType.R2B) {
            if (!within(
                    internal.amount(), external.amount(), amountTol(tolerance, internal.amount())))
                failures.add(ReasonCode.AMOUNT_DIFF);
            if (Math.abs(days(internal.valueDate(), external.valueDate(), context.calendar()))
                    > tolerance.dateBusinessDays()) failures.add(ReasonCode.VALUE_DATE_DIFF);
        } else if (!within(
                internal.closingBalance(),
                external.closingBalance(),
                amountTol(tolerance, internal.closingBalance()))) {
            failures.add(ReasonCode.BALANCE_DIFF);
        }
        return failures;
    }

    private static BigDecimal signed(ReconType type, MatchRecord internal, MatchRecord external) {
        if (type == ReconType.R4 || type == ReconType.R5) {
            var quantity = internal == null ? ZERO : internal.quantity();
            return quantity.subtract(external == null ? ZERO : external.quantity(), MC);
        }
        BigDecimal internalValue =
                type == ReconType.R1
                        ? internal == null ? null : internal.quantity()
                        : type == ReconType.R2A
                                ? internal == null ? null : internal.closingBalance()
                                : internal == null ? null : internal.amount();
        BigDecimal externalValue =
                type == ReconType.R1
                        ? external == null ? null : external.quantity()
                        : type == ReconType.R2A
                                ? external == null ? null : external.closingBalance()
                                : external == null ? null : external.amount();
        return (internalValue == null ? ZERO : internalValue)
                .subtract(externalValue == null ? ZERO : externalValue, MC)
                .setScale(2, RoundingMode.HALF_UP);
    }

    private static void p4(
            MatchInput in,
            List<Match> matches,
            List<Break> breaks,
            List<MatchRecord> allI,
            List<MatchRecord> allE,
            MatchContext ctx) {
        var missI =
                breaks.stream()
                        .filter(
                                br ->
                                        br.reason() == ReasonCode.MISSING_EXTERNAL
                                                && br.internalIds().size() == 1)
                        .toList();
        var missE =
                breaks.stream()
                        .filter(
                                br ->
                                        br.reason() == ReasonCode.MISSING_INTERNAL
                                                && br.externalIds().size() == 1)
                        .toList();
        var byIdI = allI.stream().collect(Collectors.toMap(MatchRecord::recordId, r -> r));
        var byIdE = allE.stream().collect(Collectors.toMap(MatchRecord::recordId, r -> r));
        var usedI = new HashSet<String>();
        var usedE = new HashSet<String>();
        var missIByKey =
                missI.stream()
                        .collect(
                                Collectors.groupingBy(
                                        b ->
                                                crossKey(
                                                        in.type(),
                                                        byIdI.get(b.internalIds().get(0)))));
        var missEByKey =
                missE.stream()
                        .collect(
                                Collectors.groupingBy(
                                        b ->
                                                crossKey(
                                                        in.type(),
                                                        byIdE.get(b.externalIds().get(0)))));
        var removedBreaks = new HashSet<Break>();
        var addedBreaks = new ArrayList<Break>();
        for (var internalBreak : missI) {
            String internalId = internalBreak.internalIds().get(0);
            var internal = byIdI.get(internalId);
            if (internal == null || usedI.contains(internalId)) continue;
            String key = crossKey(in.type(), internal);
            var sameKeyInternal = missIByKey.getOrDefault(key, List.of());
            var sameKeyExternal = missEByKey.getOrDefault(key, List.of());
            if (sameKeyInternal.size() != 1 || sameKeyExternal.size() != 1) continue;
            var externalBreak = sameKeyExternal.get(0);
            String externalId = externalBreak.externalIds().get(0);
            var external = byIdE.get(externalId);
            if (external == null
                    || usedE.contains(externalId)
                    || !crossEligible(in.type(), internal, external, ctx)) continue;
            removedBreaks.add(internalBreak);
            removedBreaks.add(externalBreak);
            addedBreaks.add(
                    makeBreak(
                            in,
                            PassLabel.P4,
                            ReasonCode.CCY_MISMATCH,
                            List.of(internal),
                            List.of(external),
                            null,
                            false,
                            securityOrRef(in.type(), internal)));
            usedI.add(internalId);
            usedE.add(externalId);
        }
        breaks.removeAll(removedBreaks);
        breaks.addAll(addedBreaks);
    }

    private static String crossKey(ReconType type, MatchRecord record) {
        return switch (type) {
            case R5 -> join(record.accountId(), record.securityId(), date(record.tradeDate()));
            case R1, R4 -> join(record.accountId(), record.securityId());
            case R3 ->
                    join(
                            record.accountId(),
                            record.securityId(),
                            record.tradeSide(),
                            date(record.tradeDate()));
            case R2B ->
                    join(
                            record.accountId(),
                            record.ref(),
                            record.movementType(),
                            date(record.valueDate()));
            case R2A -> record.accountId();
        };
    }

    private static boolean crossEligible(
            ReconType t, MatchRecord i, MatchRecord e, MatchContext ctx) {
        if (!eq(i.accountId(), e.accountId()) || eq(i.ccy(), e.ccy())) return false;
        if (t == ReconType.R1 || t == ReconType.R4 || t == ReconType.R5)
            return eq(i.securityId(), e.securityId())
                    && (t != ReconType.R5 || eq(i.tradeDate(), e.tradeDate()))
                    && within(
                            i.quantity(), e.quantity(), ctx.rules().forType(t).quantityAbsolute());
        if (t == ReconType.R3)
            return eq(i.securityId(), e.securityId())
                    && eq(i.tradeSide(), e.tradeSide())
                    && eq(i.tradeDate(), e.tradeDate())
                    && within(
                            i.quantity(), e.quantity(), ctx.rules().forType(t).quantityAbsolute());
        if (t == ReconType.R2B)
            return eq(i.ref(), e.ref())
                    && eq(i.movementType(), e.movementType())
                    && eq(i.valueDate(), e.valueDate());
        return t == ReconType.R2A;
    }

    private static Break makeBreak(
            MatchInput input,
            PassLabel pass,
            ReasonCode reason,
            List<MatchRecord> internal,
            List<MatchRecord> external,
            BigDecimal diff,
            Boolean explained,
            String securityOrRef) {
        String account =
                Stream.concat(internal.stream(), external.stream())
                        .map(MatchRecord::accountId)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElse("");
        String keySecurity = securityOrRef == null ? "" : securityOrRef;
        String currency =
                Stream.concat(internal.stream(), external.stream())
                        .map(MatchRecord::ccy)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElse(null);
        var internalIds = ids(internal, Side.INT);
        var externalIds = ids(external, Side.EXT);
        String breakKey = BreakKeys.of(input.type(), input.fundId(), account, keySecurity,
                ReasonFamily.of(input.type(), reason),
                BreakKeys.detailIdentity(input.type(), internalIds, externalIds));
        return new Break(
                pass,
                reason,
                List.of(),
                explained,
                internalIds,
                externalIds,
                diff,
                account,
                keySecurity,
                breakKey,
                currency);
    }

    private static Break makeBreak(
            MatchInput in,
            PassLabel p,
            ReasonCode r,
            List<MatchRecord> i,
            List<MatchRecord> e,
            BigDecimal d,
            boolean explained,
            String sr) {
        return makeBreak(
                in,
                p,
                r,
                i,
                e,
                d,
                r == ReasonCode.BALANCE_DIFF ? Boolean.valueOf(explained) : null,
                sr);
    }

    private static List<String> ids(List<MatchRecord> rs, Side s) {
        return rs.stream().filter(r -> r.side() == s).map(MatchRecord::recordId).sorted().toList();
    }

    private static String securityOrRef(ReconType type, MatchRecord record) {
        return switch (type) {
            case R1, R4, R5 -> record.securityId();
            case R3 -> join(record.securityId(), record.tradeSide(), date(record.tradeDate()));
            case R2B -> record.ref();
            case R2A -> record.ccy();
        };
    }

    private static BigDecimal amountTol(ToleranceRules r, BigDecimal internal) {
        return r.amountAbsolute()
                .min((internal == null ? ZERO : internal.abs()).multiply(r.amountRelative(), MC));
    }

    private static BigDecimal effectiveAmount(
            ToleranceRules r, BigDecimal internal, BigDecimal total) {
        return r.amountAbsolute()
                .min((internal == null ? ZERO : internal.abs()).multiply(r.amountRelative(), MC));
    }

    private static boolean within(BigDecimal a, BigDecimal b, BigDecimal tol) {
        return a == null || b == null ? a == b : diff(a, b).compareTo(tol) <= 0;
    }

    private static boolean within(BigDecimal a, BigDecimal b, BigDecimal tol, boolean bp) {
        return a == null || b == null ? a == b : bps(a, b).compareTo(tol) <= 0;
    }

    private static BigDecimal bps(BigDecimal first, BigDecimal second) {
        if (first == null || second == null) return ZERO;
        if (first.signum() == 0)
            return first.compareTo(second) == 0 ? ZERO : new BigDecimal("1E99");
        return diff(first, second).multiply(new BigDecimal("10000"), MC).divide(first.abs(), MC);
    }

    private static BigDecimal ratio(BigDecimal difference, BigDecimal tolerance) {
        if (difference == null || difference.signum() == 0) return ZERO;
        if (tolerance == null || tolerance.signum() == 0) return new BigDecimal("1E99");
        return difference.divide(tolerance, MC);
    }

    private static BigDecimal diff(BigDecimal a, BigDecimal b) {
        return (a == null ? ZERO : a).subtract(b == null ? ZERO : b, MC).abs();
    }

    private static long days(LocalDate first, LocalDate second, BusinessCalendar calendar) {
        if (first == null || second == null) return first == second ? 0 : Long.MAX_VALUE / 2;
        LocalDate start = first.isBefore(second) ? first : second;
        LocalDate end = first.isBefore(second) ? second : first;
        return Math.abs(calendar.businessDaysBetween(start, end));
    }

    private static boolean same(BigDecimal a, BigDecimal b) {
        return a == null ? b == null : b != null && a.compareTo(b) == 0;
    }

    private static boolean eq(Object a, Object b) {
        return Objects.equals(a, b);
    }

    private static String val(BigDecimal x) {
        return x == null ? "" : x.stripTrailingZeros().toPlainString();
    }

    private static String date(LocalDate d) {
        return d == null ? "" : d.toString();
    }

    private static String key(String s) {
        return s;
    }

    private static String businessFingerprint(MatchRecord r) {
        return join(
                r.fundId(),
                r.accountId(),
                r.securityId(),
                r.ccy(),
                r.tradeSide(),
                date(r.tradeDate()),
                date(r.settleDate()),
                date(r.valueDate()),
                val(r.quantity()),
                val(r.price()),
                val(r.amount()),
                r.movementType(),
                r.ref(),
                r.blockId(),
                val(r.openingBalance()),
                val(r.closingBalance()));
    }

    private static MatchRecord withSecurity(MatchRecord r, String s) {
        return new MatchRecord(
                r.recordId(),
                r.side(),
                r.sourceId(),
                r.fundId(),
                r.accountId(),
                s,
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

    private static List<MatchRecord> sorted(Collection<MatchRecord> x) {
        return x.stream()
                .sorted(Comparator.comparing(MatchRecord::recordId))
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private static Set<String> warnings(
            ReconType t, MatchRecord i, MatchRecord e, ToleranceRules r) {
        return t == ReconType.R1
                        && i.price() != null
                        && e.price() != null
                        && bps(i.price(), e.price()).compareTo(new BigDecimal("5")) > 0
                ? Set.of("PRICE_WARNING")
                : Set.of();
    }
}
