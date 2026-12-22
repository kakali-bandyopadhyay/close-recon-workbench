package dev.closerecon.core.valuation;

import java.io.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.*;

public record SecurityTerms(
        String securityId, BigDecimal coupon, int frequency, String dayCount,
        LocalDate lastCouponDate, LocalDate nextCouponDate, BigDecimal notionalPerUnit) {
    public static Map<String, SecurityTerms> fromCsv(InputStream csv) throws IOException {
        var terms = new TreeMap<String, SecurityTerms>();
        try (var reader = new BufferedReader(new InputStreamReader(csv, StandardCharsets.UTF_8))) {
            reader.readLine();
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) continue;
                var f = line.split(",", -1);
                if (f.length != 7) throw new IOException("Malformed security terms row");
                var row = new SecurityTerms(f[0], new BigDecimal(f[1]), Integer.parseInt(f[2]), f[3],
                        LocalDate.parse(f[4]), LocalDate.parse(f[5]), new BigDecimal(f[6]));
                if (terms.put(f[0], row) != null) throw new IOException("Duplicate terms for " + f[0]);
            }
        }
        return Map.copyOf(terms);
    }
}
