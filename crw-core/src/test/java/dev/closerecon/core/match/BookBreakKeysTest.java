package dev.closerecon.core.match;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.*;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.*;
import java.util.List;

class BookBreakKeysTest {
    @Test
    void matchesAllBookVectors() throws IOException {
        var rows = Files.readAllLines(Path.of("../fixtures/k3_break_key_vectors.csv"));
        assertThat(rows).hasSize(6);
        for (String line : rows.subList(1, rows.size())) {
            var row = line.split(",");
            var f = row[0].split("\\|", 6);
            assertThat(BreakKeys.of(ReconType.valueOf(f[0]), f[1], f[2], f[3],
                    ReasonFamily.valueOf(f[4]), f.length == 6 ? f[5] : null)).isEqualTo(row[1]);
        }
    }

    @Test
    void keysKeepBookOrderAndStableFamilies() {
        var i = List.of("I:2", "I:1");
        var a = List.of("A:Y", "A:X");
        assertThat(BreakKeys.detailIdentity(ReconType.R5, i, a)).isEqualTo("I:1|I:2|A:X|A:Y");
        assertThat(BreakKeys.detailIdentity(ReconType.R4, i, a)).isEmpty();
        assertThat(ReasonFamily.of(ReconType.R4, ReasonCode.QTY_DIFF))
                .isEqualTo(ReasonFamily.of(ReasonCode.TIMING_EXPLAINED));
        assertThat(ReasonFamily.of(ReconType.R4, ReasonCode.PRICE_DIFF)).isEqualTo(ReasonFamily.PRICE);
        assertThat(ReasonFamily.of(ReconType.R5, ReasonCode.LOT_COST_DIFF)).isEqualTo(ReasonFamily.DIFF);
        assertThat(BreakKeys.of(ReconType.R2A, "f", "a", "USD", ReasonFamily.BALANCE, " "))
                .isEqualTo(BreakKeys.of(ReconType.R2A, "f", "a", "USD", ReasonFamily.BALANCE));
    }

    @Test
    void readsBookTolerances() throws IOException {
        var rules = MatchRules.fromYaml(Files.newInputStream(Path.of("../config/match-rules.yml")));
        assertThat(rules.forType(ReconType.R4).priceBasisPoints()).isEqualByComparingTo("5");
        assertThat(rules.forType(ReconType.R5).priceBasisPoints()).isEqualByComparingTo("1");
        assertThat(rules.books().fxBasisPoints()).isEqualByComparingTo("1");
        assertThat(rules.books().accrualAbsolute()).isEqualByComparingTo("1");
        assertThat(rules.books().bookCostAbsolute()).isEqualByComparingTo("1");
        assertThat(rules.books().bookCostRelative()).isEqualByComparingTo("0.0001");
    }
}
