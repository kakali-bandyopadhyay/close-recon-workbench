package dev.closerecon.core.lots;

import static dev.closerecon.core.BookFixtures.*;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Stream;

class LotReliefOracleTest {
    static Stream<String> cases() throws IOException {
        return rows("relief_lots").stream().map(r -> r[0]).distinct();
    }

    @ParameterizedTest
    @MethodSource("cases")
    void comparesEveryAllocationShortfallRemainderAndWarning(String id) throws IOException {
        var inputs = rows("relief_lots").stream().filter(r -> id.equals(r[0])).toList();
        var method = ReliefMethod.valueOf(inputs.getFirst()[1]);
        var lots = inputs.stream().map(r -> new ReliefLot(r[2], LocalDate.parse(r[3]),
                instant(r[4]), Long.parseLong(r[5]), decimal(r[6]), decimal(r[7]))).toList();
        var sells = rows("relief_sells").stream().filter(r -> id.equals(r[0]))
                .map(r -> new ReliefSell(r[1], instant(r[2]), decimal(r[3]), optional(r[4]))).toList();
        var expected = new ArrayList<Allocation>();
        var remaining = new TreeMap<String, BigDecimal>();
        var shortfall = new TreeMap<String, BigDecimal>();
        var warnings = new ArrayList<ReliefWarning>();
        for (var row : rows("relief_expected")) {
            if (!id.equals(row[0])) continue;
            switch (row[1]) {
                case "ALLOC" -> expected.add(new Allocation(row[2], row[3], decimal(row[4])));
                case "REMAINING" -> remaining.put(row[3], decimal(row[4]));
                case "SHORTFALL" -> shortfall.put(row[2], decimal(row[4]));
                case "WARNING" -> warnings.add(new ReliefWarning(row[2], row[5]));
                default -> throw new AssertionError(row[1]);
            }
        }
        assertThat(LotRelief.relieve(method, DATE, lots, sells))
                .isEqualTo(new ReliefResult(expected, remaining, shortfall, warnings));
    }
}
