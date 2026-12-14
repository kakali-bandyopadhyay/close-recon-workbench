package dev.closerecon.core.match;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.*;

import org.junit.jupiter.api.Test;

import java.nio.file.*;

class BreakKeysTest {
    @Test
    void matchesFixtureVectorAndMapsEveryReason() throws Exception {
        var lines = Files.readAllLines(Path.of("../fixtures/k1_break_key_vector.csv"));
        var cells = lines.get(1).split(",", -1);
        var input = cells[0].split("\\|");
        assertThat(
                        BreakKeys.of(
                                ReconType.valueOf(input[0]),
                                input[1],
                                input[2],
                                input[3],
                                ReasonFamily.valueOf(input[4])))
                .isEqualTo(cells[1]);
        for (var code : ReasonCode.values()) assertThat(ReasonFamily.of(code)).isNotNull();
    }
}
