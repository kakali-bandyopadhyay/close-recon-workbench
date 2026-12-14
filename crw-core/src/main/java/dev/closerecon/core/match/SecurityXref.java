package dev.closerecon.core.match;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

public final class SecurityXref {
    private final Map<String, String> mappings;

    private SecurityXref(Map<String, String> mappings) {
        this.mappings = Map.copyOf(mappings);
    }

    public static SecurityXref fromCsv(InputStream csv) throws IOException {
        var map = new HashMap<String, String>();
        try (var reader = new BufferedReader(new InputStreamReader(csv, StandardCharsets.UTF_8))) {
            String line;
            boolean header = true;
            while ((line = reader.readLine()) != null) {
                if (header) {
                    header = false;
                    continue;
                }
                if (line.isBlank()) continue;
                var c = line.split(",", -1);
                if (c.length >= 3) map.put(c[0] + "|" + c[1], c[2]);
            }
        }
        return new SecurityXref(map);
    }

    public Optional<String> resolve(String sourceId, String externalId) {
        return Optional.ofNullable(mappings.get(sourceId + "|" + externalId));
    }
}
