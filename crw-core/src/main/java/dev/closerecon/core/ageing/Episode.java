package dev.closerecon.core.ageing;

import java.time.LocalDate;
import java.util.Objects;

public record Episode(
        String breakKey,
        int episodeNo,
        LocalDate firstSeen,
        LocalDate lastSeen,
        LocalDate resolvedOn,
        EpisodeStatus status) {
    public Episode {
        Objects.requireNonNull(breakKey);
        Objects.requireNonNull(firstSeen);
        Objects.requireNonNull(lastSeen);
        Objects.requireNonNull(status);
        if (episodeNo < 1) throw new IllegalArgumentException("episodeNo must be positive");
        if (status == EpisodeStatus.OPEN && resolvedOn != null)
            throw new IllegalArgumentException("OPEN episode cannot have resolvedOn");
        if (status == EpisodeStatus.RESOLVED && resolvedOn == null)
            throw new IllegalArgumentException("RESOLVED episode requires resolvedOn");
    }

    public boolean contains(LocalDate d) {
        return !d.isBefore(firstSeen) && (resolvedOn == null || d.isBefore(resolvedOn));
    }
}
