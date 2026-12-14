package dev.closerecon.core.ageing;

import java.util.*;

public final class CommentaryPlacement {
    private CommentaryPlacement() {}

    public static Map<Episode, List<Commentary>> attach(
            List<Episode> episodes, List<Commentary> all) {
        var out = new LinkedHashMap<Episode, List<Commentary>>();
        for (Episode e : episodes) {
            var matches =
                    all.stream()
                            .filter(
                                    c ->
                                            c.breakKey().equals(e.breakKey())
                                                    && e.contains(c.asOfDate()))
                            .toList();
            if (!matches.isEmpty()) out.put(e, matches);
        }
        var immutable = new LinkedHashMap<Episode, List<Commentary>>();
        out.forEach((e, cs) -> immutable.put(e, List.copyOf(cs)));
        return Collections.unmodifiableMap(immutable);
    }

    public static List<Commentary> unattached(List<Episode> episodes, List<Commentary> all) {
        return all.stream()
                .filter(
                        c ->
                                episodes.stream()
                                        .noneMatch(
                                                e ->
                                                        e.breakKey().equals(c.breakKey())
                                                                && e.contains(c.asOfDate())))
                .toList();
    }
}
