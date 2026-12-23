package dev.closerecon.service.runs;

import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.UsdEffectStatus;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

public final class UsdEffect {
    private UsdEffect() {
    }

    public static Result calculate(ReconType type, ReasonCode reason, List<String> internalIds,
                                   List<String> externalIds, Map<String, MatchRecord> records,
                                   BigDecimal fxRate) {
        MatchRecord internal = first(internalIds, records);
        MatchRecord external = first(externalIds, records);
        BigDecimal exposure = exposure(type, reason, internalIds, externalIds, records, internal, external);
        if (exposure == null || fxRate == null || fxRate.signum() <= 0) {
            return new Result(null, UsdEffectStatus.INPUT_INVALID);
        }
        return new Result(exposure.abs().multiply(fxRate), UsdEffectStatus.COMPUTED);
    }

    private static BigDecimal exposure(ReconType type, ReasonCode reason, List<String> internalIds,
                                       List<String> externalIds, Map<String, MatchRecord> records,
                                       MatchRecord internal, MatchRecord external) {
        return switch (type) {
            case R4 -> null;
            case R5 -> r5(reason, internalIds, externalIds, records, internal, external);
            case R1 -> r1(reason, internal, external);
            case R2A -> r2a(reason, internal, external);
            case R2B -> r2b(reason, internalIds, externalIds, records, internal, external);
            case R3 -> r3(reason, internalIds, externalIds, records, internal, external);
        };
    }

    private static BigDecimal r5(ReasonCode reason, List<String> internalIds, List<String> externalIds,
                                 Map<String, MatchRecord> records, MatchRecord internal, MatchRecord external) {
        return switch (reason) {
            case MISSING_INTERNAL, MISSING_EXTERNAL, SECURITY_ID_UNMAPPED ->
                    grossPosition(present(internal, external));
            case MANY_TO_ONE_UNRESOLVED, MANY_TO_ONE_AMBIGUOUS -> grossPosition(
                    manyToOneTarget(internalIds, externalIds, records, internal, external));
            case QTY_DIFF -> internal == null || external == null || internal.quantity() == null
                    || external.quantity() == null || !valid(external.price()) ? null
                    : internal.quantity().subtract(external.quantity()).abs().multiply(external.price());
            case LOT_COST_DIFF -> internal == null || external == null || external.quantity() == null
                    || internal.price() == null || external.price() == null ? null
                    : external.quantity().multiply(internal.price().subtract(external.price()).abs());
            case CCY_MISMATCH -> grossPosition(internal != null ? internal : external);
            default -> null;
        };
    }

    public static Result calculateR4(ReasonCode reason, List<String> internalIds, List<String> externalIds,
                                     Map<String, PositionValue> iborValues,
                                     Map<String, PositionValue> aborValues) {
        if (!List.of(ReasonCode.MISSING_INTERNAL, ReasonCode.MISSING_EXTERNAL, ReasonCode.CCY_MISMATCH,
                ReasonCode.SECURITY_ID_UNMAPPED, ReasonCode.DUPLICATE_EXTERNAL).contains(reason)) {
            throw new IllegalArgumentException("Unsupported R4 effect reason: " + reason);
        }
        PositionValue value;
        if (reason == ReasonCode.MISSING_INTERNAL) {
            value = firstValid(externalIds, aborValues);
        } else if (reason == ReasonCode.MISSING_EXTERNAL) {
            value = firstValid(internalIds, iborValues);
        } else {
            value = firstValid(internalIds, iborValues);
            if (!valid(value)) value = firstValid(externalIds, aborValues);
        }
        if (!valid(value)) return new Result(null, UsdEffectStatus.INPUT_INVALID);
        return new Result(value.quantity().abs().multiply(value.price().abs()).multiply(value.fxToUsd()),
                UsdEffectStatus.COMPUTED);
    }

    private static PositionValue firstValid(List<String> ids, Map<String, PositionValue> values) {
        return ids.stream().map(values::get).filter(UsdEffect::valid).findFirst().orElse(null);
    }

    private static boolean valid(PositionValue value) {
        return value != null && value.quantity() != null && value.price() != null && value.price().signum() > 0
                && value.fxToUsd() != null && value.fxToUsd().signum() > 0;
    }

    public record PositionValue(BigDecimal quantity, BigDecimal price, BigDecimal fxToUsd) {
    }

    private static BigDecimal r1(ReasonCode reason, MatchRecord internal, MatchRecord external) {
        return switch (reason) {
            case QTY_DIFF -> {
                BigDecimal price = valid(internal == null ? null : internal.price())
                        ? internal.price() : external == null ? null : external.price();
                if (internal == null || external == null || price == null || price.signum() <= 0
                        || internal.quantity() == null || external.quantity() == null) yield null;
                yield internal.quantity().subtract(external.quantity()).abs().multiply(price);
            }
            case MISSING_INTERNAL, MISSING_EXTERNAL, SECURITY_ID_UNMAPPED, DUPLICATE_EXTERNAL,
                    CCY_MISMATCH, MANY_TO_ONE_UNRESOLVED, MANY_TO_ONE_AMBIGUOUS -> grossPosition(present(internal, external));
            default -> null;
        };
    }

    private static BigDecimal r2a(ReasonCode reason, MatchRecord internal, MatchRecord external) {
        return switch (reason) {
            case BALANCE_DIFF -> internal == null || external == null || internal.closingBalance() == null
                    || external.closingBalance() == null ? null
                    : internal.closingBalance().subtract(external.closingBalance()).abs();
            case CCY_MISMATCH, MISSING_INTERNAL, MISSING_EXTERNAL -> {
                MatchRecord record = internal != null ? internal : external;
                yield record == null ? null : positiveAmount(record.closingBalance());
            }
            default -> null;
        };
    }

    private static BigDecimal r2b(ReasonCode reason, List<String> internalIds, List<String> externalIds,
                                  Map<String, MatchRecord> records, MatchRecord internal, MatchRecord external) {
        return switch (reason) {
            case AMOUNT_DIFF -> internal == null || external == null || internal.amount() == null
                    || external.amount() == null ? null : internal.amount().subtract(external.amount()).abs();
            case VALUE_DATE_DIFF, MISSING_INTERNAL, MISSING_EXTERNAL, CCY_MISMATCH ->
                    grossMovement(present(internal, external));
            case MANY_TO_ONE_UNRESOLVED, MANY_TO_ONE_AMBIGUOUS -> grossMovement(
                    manyToOneTarget(internalIds, externalIds, records, internal, external));
            default -> null;
        };
    }

    private static BigDecimal r3(ReasonCode reason, List<String> internalIds, List<String> externalIds,
                                 Map<String, MatchRecord> records, MatchRecord internal, MatchRecord external) {
        return switch (reason) {
            case QTY_DIFF -> {
                BigDecimal price = valid(internal == null ? null : internal.price())
                        ? internal.price() : external == null ? null : external.price();
                if (internal == null || external == null || price == null || price.signum() <= 0
                        || internal.quantity() == null || external.quantity() == null) yield null;
                yield internal.quantity().subtract(external.quantity()).abs().multiply(price);
            }
            case PRICE_DIFF -> {
                if (internal == null || external == null || internal.quantity() == null
                        || !valid(internal.price()) || !valid(external.price())) yield null;
                yield internal.quantity().multiply(internal.price().subtract(external.price()).abs());
            }
            case SETTLE_DATE_DIFF, MISSING_INTERNAL, MISSING_EXTERNAL, SECURITY_ID_UNMAPPED,
                    DUPLICATE_EXTERNAL, CCY_MISMATCH -> grossPosition(present(internal, external));
            case MANY_TO_ONE_UNRESOLVED, MANY_TO_ONE_AMBIGUOUS -> grossPosition(
                    manyToOneTarget(internalIds, externalIds, records, internal, external));
            default -> null;
        };
    }

    private static MatchRecord present(MatchRecord internal, MatchRecord external) {
        return internal != null ? internal : external;
    }

    private static MatchRecord manyToOneTarget(List<String> internalIds, List<String> externalIds,
                                               Map<String, MatchRecord> records, MatchRecord internal,
                                               MatchRecord external) {
        if (internalIds.size() == 1 && externalIds.size() > 1) return records.get(internalIds.getFirst());
        if (externalIds.size() == 1 && internalIds.size() > 1) return records.get(externalIds.getFirst());
        return present(internal, external);
    }

    private static BigDecimal grossPosition(MatchRecord record) {
        if (record == null) return null;
        if (record.quantity() != null) {
            if (!valid(record.price())) return null;
            return record.quantity().abs().multiply(record.price().abs());
        }
        if (record.closingBalance() != null) return record.closingBalance().abs();
        return null;
    }

    private static BigDecimal grossMovement(MatchRecord record) {
        return record == null || record.amount() == null ? null : record.amount().abs();
    }

    private static BigDecimal positiveAmount(BigDecimal value) {
        return value == null ? null : value.abs();
    }

    private static boolean valid(BigDecimal value) {
        return value != null && value.signum() > 0;
    }

    private static MatchRecord first(List<String> ids, Map<String, MatchRecord> records) {
        return ids.stream().map(records::get).filter(java.util.Objects::nonNull).findFirst().orElse(null);
    }

    public record Result(BigDecimal usdEffect, UsdEffectStatus status) {
    }
}
