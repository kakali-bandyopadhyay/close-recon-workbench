package dev.closerecon.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.simulator.gen.Csv;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Summarises the labelled truth of the standard scenario after corrections, over all funds. */
@Tag("eval")
class StandardMetricsTest {
  @Test
  void writesCountsPerReconciliationTypeAndDay() throws Exception {
    var truth = Csv.rows(new SimulatorGenerator(Path.of("..", "config")).generate(42).groundTruth());
    Map<String, Integer> counts = new TreeMap<>();
    int rows = 0;
    for (Map<String, String> row : truth) {
      if (!"FINAL".equals(row.get("stage"))) continue;
      rows++;
      String prefix = row.get("recon_type") + "," + row.get("as_of_date") + ",";
      counts.merge(prefix + "records_in,internal", ids(row.get("internal_ids")), Integer::sum);
      counts.merge(prefix + "records_in,external", ids(row.get("external_ids")), Integer::sum);
      boolean match = "MATCH".equals(row.get("outcome"));
      counts.merge(prefix + (match ? "match_rows," + row.get("pass") : "breaks," + row.get("reason_code")),
          1, Integer::sum);
    }
    List<String> lines = new ArrayList<>();
    lines.add("recon_type,as_of_date,metric,key,value");
    counts.forEach((name, count) -> lines.add(name + "," + count));
    Path output = Path.of("..", "runs", "sim", "42", "metrics.csv");
    Files.createDirectories(output.getParent());
    Files.write(output, lines);

    int outcomes = counts.entrySet().stream().filter(e -> !e.getKey().contains(",records_in,"))
        .mapToInt(Map.Entry::getValue).sum();
    assertThat(outcomes).isEqualTo(rows).isPositive();
    assertThat(counts.keySet()).extracting(name -> name.substring(0, name.indexOf(',')))
        .contains("R1", "R2A", "R2B", "R3");
  }

  private static int ids(String cell) {
    return cell.isEmpty() ? 0 : cell.split("\\|").length;
  }
}
