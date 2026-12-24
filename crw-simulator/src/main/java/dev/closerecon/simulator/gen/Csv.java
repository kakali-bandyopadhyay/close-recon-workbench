package dev.closerecon.simulator.gen;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Reads and writes comma-separated rows whose cells may be quoted. A cell never spans two lines. */
public final class Csv {
  private Csv() {}

  /** One map per data row, keyed by the header in the first line. */
  public static List<Map<String, String>> rows(List<String> lines) {
    List<String> header = cells(lines.getFirst());
    List<Map<String, String>> rows = new ArrayList<>();
    for (String line : lines.subList(1, lines.size())) {
      List<String> cells = cells(line);
      if (cells.size() != header.size())
        throw new IllegalArgumentException("Expected " + header.size() + " cells: " + line);
      Map<String, String> row = new LinkedHashMap<>();
      for (int i = 0; i < header.size(); i++) row.put(header.get(i), cells.get(i));
      rows.add(row);
    }
    return rows;
  }

  public static List<String> cells(String line) {
    List<String> cells = new ArrayList<>();
    StringBuilder cell = new StringBuilder();
    boolean quoted = false;
    for (int i = 0; i < line.length(); i++) {
      char c = line.charAt(i);
      if (quoted && c == '"' && i + 1 < line.length() && line.charAt(i + 1) == '"') {
        cell.append(c);
        i++;
      } else if (c == '"') {
        quoted = !quoted;
      } else if (c == ',' && !quoted) {
        cells.add(cell.toString());
        cell.setLength(0);
      } else {
        cell.append(c);
      }
    }
    cells.add(cell.toString());
    return cells;
  }

  public static String line(List<String> cells) {
    return cells.stream()
        .map(c -> c.contains(",") || c.contains("\"") ? "\"" + c.replace("\"", "\"\"") + "\"" : c)
        .collect(Collectors.joining(","));
  }

  /** The row's values in header order; a missing value becomes an empty cell. */
  public static String line(List<String> header, Map<String, String> row) {
    return line(header.stream().map(name -> row.getOrDefault(name, "")).toList());
  }
}
