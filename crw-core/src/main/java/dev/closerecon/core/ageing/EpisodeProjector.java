package dev.closerecon.core.ageing;

import java.time.LocalDate;
import java.util.*;

public final class EpisodeProjector {
    private EpisodeProjector() {}

    public static List<Episode> project(
            Collection<RunView> runs, Map<LocalDate, String> lockedRunIdByDate) {
        var effective = EffectiveRuns.select(runs, lockedRunIdByDate);
        var allKeys = new TreeSet<String>();
        runs.forEach(r -> allKeys.addAll(r.breakKeys()));
        var active = new HashMap<String, Episode>();
        var counts = new HashMap<String, Integer>();
        var result = new ArrayList<Episode>();
        for (var entry : effective.entrySet()) {
            LocalDate date = entry.getKey();
            Set<String> present = entry.getValue().breakKeys();
            for (String key : allKeys) {
                Episode open = active.get(key);
                if (open != null && !present.contains(key)) {
                    Episode closed =
                            new Episode(
                                    key,
                                    open.episodeNo(),
                                    open.firstSeen(),
                                    open.lastSeen(),
                                    date,
                                    EpisodeStatus.RESOLVED);
                    result.set(result.indexOf(open), closed);
                    active.remove(key);
                } else if (open != null) {
                    Episode extended =
                            new Episode(
                                    key,
                                    open.episodeNo(),
                                    open.firstSeen(),
                                    date,
                                    null,
                                    EpisodeStatus.OPEN);
                    result.set(result.indexOf(open), extended);
                    active.put(key, extended);
                } else if (present.contains(key)) {
                    int no = counts.merge(key, 1, Integer::sum);
                    Episode created = new Episode(key, no, date, date, null, EpisodeStatus.OPEN);
                    result.add(created);
                    active.put(key, created);
                }
            }
        }
        result.sort(Comparator.comparing(Episode::breakKey).thenComparingInt(Episode::episodeNo));
        return List.copyOf(result);
    }
}
