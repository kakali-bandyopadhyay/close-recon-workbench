package dev.closerecon.core.lots;

import java.util.Map;

public record ReliefPolicy(
        ReliefMethod iborDefault, ReliefMethod aborDefault,
        Map<String, ReliefMethod> iborOverrides, Map<String, ReliefMethod> aborOverrides) {
    public ReliefPolicy {
        iborOverrides = Map.copyOf(iborOverrides);
        aborOverrides = Map.copyOf(aborOverrides);
    }

    public ReliefMethod ibor(String security) {
        return iborOverrides.getOrDefault(security, iborDefault);
    }

    public ReliefMethod abor(String security) {
        return aborOverrides.getOrDefault(security, aborDefault);
    }
}
