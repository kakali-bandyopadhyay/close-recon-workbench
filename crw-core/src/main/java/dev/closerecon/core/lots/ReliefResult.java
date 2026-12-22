package dev.closerecon.core.lots;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public record ReliefResult(
        List<Allocation> allocations, Map<String, BigDecimal> remaining,
        Map<String, BigDecimal> shortfall, List<ReliefWarning> warnings) {
    public ReliefResult {
        allocations = List.copyOf(allocations);
        remaining = Collections.unmodifiableMap(new TreeMap<>(remaining));
        shortfall = Collections.unmodifiableMap(new TreeMap<>(shortfall));
        warnings = List.copyOf(warnings);
    }
}
