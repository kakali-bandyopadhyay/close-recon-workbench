package dev.closerecon.core.match;

import java.util.*;
import java.util.stream.Stream;

public record MatchResult(List<Match> matches, List<Break> breaks) {
    public MatchResult {
        Comparator<List<String>> ids = Comparator.comparing(MatchResult::smallest);
        matches =
                matches.stream()
                        .sorted(
                                Comparator.comparing(
                                        m ->
                                                smallest(
                                                        Stream.concat(
                                                                        m.internalIds().stream(),
                                                                        m.externalIds().stream())
                                                                .toList())))
                        .toList();
        breaks =
                breaks.stream()
                        .sorted(
                                Comparator.comparing(
                                        b ->
                                                smallest(
                                                        Stream.concat(
                                                                        b.internalIds().stream(),
                                                                        b.externalIds().stream())
                                                                .toList())))
                        .toList();
    }

    private static String smallest(List<String> ids) {
        return ids.stream().min(String::compareTo).orElse("");
    }
}
