package dev.closerecon.core.match;

import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.UsdEffectStatus;

import java.math.BigDecimal;
import java.util.*;

public record BookBreak(
        Break core, String component, String detailIdentity, BigDecimal usdEffect,
        UsdEffectStatus usdEffectStatus, Map<String, Object> details,
        List<String> explainingMessageIds, List<String> linkedBreakKeys) {
    public BookBreak {
        details = Collections.unmodifiableMap(new TreeMap<>(details));
        explainingMessageIds = explainingMessageIds.stream().sorted().toList();
        linkedBreakKeys = linkedBreakKeys.stream().sorted().toList();
    }

    /** The service supplies one-sided and lot-level USD effects. */
    public static BookBreak fromMatcher(ReconType type, Break core) {
        return new BookBreak(core, null,
                BreakKeys.detailIdentity(type, core.internalIds(), core.externalIds()),
                null, null, Map.of(), List.of(), List.of());
    }

    public static final Comparator<BookBreak> ORDER = Comparator
            .comparing((BookBreak b) -> b.core.accountId())
            .thenComparing(b -> b.core.securityOrRef())
            .thenComparing(b -> b.core.ccy())
            .thenComparing(b -> b.core.reason().name())
            .thenComparing(b -> b.core.breakKey());
}
