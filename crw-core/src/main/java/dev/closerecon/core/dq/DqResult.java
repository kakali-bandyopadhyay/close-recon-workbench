package dev.closerecon.core.dq;

import dev.closerecon.core.model.DqSeverity;
import java.util.List;
import java.util.Map;

public record DqResult(String code, DqSeverity severity, long count, List<String> sampleIds, Map<String, Object> details) {
    public DqResult {
        sampleIds = List.copyOf(sampleIds);
        details = Map.copyOf(details);
        if (sampleIds.size() > 10) throw new IllegalArgumentException("DQ samples are limited to 10 ids");
    }
}
