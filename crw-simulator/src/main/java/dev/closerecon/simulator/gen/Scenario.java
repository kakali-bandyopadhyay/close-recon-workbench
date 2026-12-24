package dev.closerecon.simulator.gen;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** Stable, fully materialized simulator output. */
public record Scenario(
    long seed,
    List<String> records,
    List<String> manifests,
    List<String> groundTruth,
    List<String> groundTruthRuns,
    List<String> groundTruthEpisodes,
    List<String> publishPlan,
    List<String> corrections,
    List<String> correctionManifests,
    List<String> afterCutoff,
    List<String> afterCutoffManifests,
    List<String> late,
    List<String> lateManifests,
    List<String> groundTruthChecks) {
  public Scenario(
      long seed,
      List<String> records,
      List<String> manifests,
      List<String> groundTruth,
      List<String> groundTruthRuns,
      List<String> groundTruthEpisodes,
      List<String> publishPlan,
      List<String> corrections,
      List<String> correctionManifests,
      List<String> afterCutoff,
      List<String> afterCutoffManifests,
      List<String> late,
      List<String> lateManifests) {
    this(seed, records, manifests, groundTruth, groundTruthRuns, groundTruthEpisodes, publishPlan,
        corrections, correctionManifests, afterCutoff, afterCutoffManifests, late, lateManifests,
        List.of());
  }

  public Scenario {
    records = List.copyOf(records);
    manifests = List.copyOf(manifests);
    groundTruth = List.copyOf(groundTruth);
    groundTruthRuns = List.copyOf(groundTruthRuns);
    groundTruthEpisodes = List.copyOf(groundTruthEpisodes);
    publishPlan = List.copyOf(publishPlan);
    corrections = List.copyOf(corrections);
    correctionManifests = List.copyOf(correctionManifests);
    afterCutoff = List.copyOf(afterCutoff);
    afterCutoffManifests = List.copyOf(afterCutoffManifests);
    late = List.copyOf(late);
    lateManifests = List.copyOf(lateManifests);
    groundTruthChecks = List.copyOf(groundTruthChecks);
  }

  public void writeTo(Path dir) throws IOException {
    Files.createDirectories(dir);
    write(dir.resolve("records_BASE.jsonl"), records);
    write(dir.resolve("records_CORRECTIONS.jsonl"), corrections);
    write(dir.resolve("records_AFTER_CUTOFF.jsonl"), afterCutoff);
    write(dir.resolve("records_LATE.jsonl"), late);
    write(dir.resolve("manifests_BASE.jsonl"), manifests);
    write(dir.resolve("manifests_CORRECTIONS.jsonl"), correctionManifests);
    write(dir.resolve("manifests_AFTER_CUTOFF.jsonl"), afterCutoffManifests);
    write(dir.resolve("manifests_LATE.jsonl"), lateManifests);
    write(dir.resolve("ground_truth.csv"), groundTruth);
    write(dir.resolve("ground_truth_runs.csv"), groundTruthRuns);
    write(dir.resolve("ground_truth_episodes.csv"), groundTruthEpisodes);
    write(dir.resolve("publish_plan.csv"), publishPlan);
    if (!groundTruthChecks.isEmpty()) write(dir.resolve("ground_truth_checks.csv"), groundTruthChecks);
  }

  public List<String> recordsFor(String phase) {
    return switch (phase) {
      case "BASE" -> records;
      case "CORRECTIONS" -> corrections;
      case "AFTER_CUTOFF" -> afterCutoff;
      case "LATE" -> late;
      default -> throw new IllegalArgumentException("Unknown phase " + phase);
    };
  }

  public List<String> manifestsFor(String phase) {
    return switch (phase) {
      case "BASE" -> manifests;
      case "CORRECTIONS" -> correctionManifests;
      case "AFTER_CUTOFF" -> afterCutoffManifests;
      case "LATE" -> lateManifests;
      default -> throw new IllegalArgumentException("Unknown phase " + phase);
    };
  }

  private static void write(Path path, List<String> lines) throws IOException {
    String value = String.join("\n", lines) + (lines.isEmpty() ? "" : "\n");
    Files.writeString(path, value, StandardCharsets.UTF_8);
  }
}
