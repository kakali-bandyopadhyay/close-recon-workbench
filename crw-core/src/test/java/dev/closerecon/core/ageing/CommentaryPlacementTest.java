package dev.closerecon.core.ageing;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.*;

class CommentaryPlacementTest {
    @Test
    void attachesByEpisodeIntervalAndRetainsUnattached() {
        var d23 = LocalDate.of(2026, 12, 23);
        var d24 = d23.plusDays(1);
        var d29 = d23.plusDays(6);
        var k1 = new Episode("K1", 1, d23, d29, null, EpisodeStatus.OPEN);
        var k3old = new Episode("K3", 1, d23, d23, d24, EpisodeStatus.RESOLVED);
        var note1 = new Commentary("K1", d24, "u", "Chasing PB A");
        var note3 = new Commentary("K3", d24, "u", "PB A confirms");
        assertThat(CommentaryPlacement.attach(List.of(k1), List.of(note1)).get(k1))
                .containsExactly(note1);
        assertThat(CommentaryPlacement.unattached(List.of(k3old), List.of(note3)))
                .containsExactly(note3);
        var k3 = new Episode("K3", 1, d23, d24, null, EpisodeStatus.OPEN);
        assertThat(CommentaryPlacement.attach(List.of(k3), List.of(note3)).get(k3))
                .containsExactly(note3);
    }
}
