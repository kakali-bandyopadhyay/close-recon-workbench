package dev.closerecon.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.simulator.gen.Scenario;
import dev.closerecon.simulator.gen.BookScenarioGenerator;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/** Command line entry point for the deterministic synthetic feed simulator. */
public final class SimulatorApplication {
  private SimulatorApplication() {}

  public static void main(String[] args) throws Exception {
    long seed = 42;
    Path out = null;
    String scenarioName = "standard";
    String bootstrap = null;
    String phase = null;
    boolean writeReference = false;
    for (int i = 0; i < args.length; i++) {
      switch (args[i]) {
        case "--seed" -> seed = Long.parseLong(args[++i]);
        case "--out" -> out = Path.of(args[++i]);
        case "--scenario" -> scenarioName = args[++i];
        case "--bootstrap" -> bootstrap = args[++i];
        case "--phase" -> phase = args[++i];
        case "--write-reference" -> writeReference = true;
        case "--help" -> {
          System.out.println(
              "--scenario standard|books --seed N --out DIR [--write-reference] [--bootstrap HOST:PORT --phase"
                  + " BASE|CORRECTIONS|AFTER_CUTOFF|LATE]");
          return;
        }
        default -> throw new IllegalArgumentException("Unknown option: " + args[i]);
      }
    }
    if (!java.util.Set.of("standard", "books").contains(scenarioName))
      throw new IllegalArgumentException("Unknown scenario: " + scenarioName);
    boolean books = scenarioName.equals("books");
    if (out == null) out = Path.of("runs", "sim", books ? "books-" + seed : "42");
    if (writeReference) SimulatorGenerator.writeReference(Path.of("config", "reference"), 42);
    Scenario scenario = books
        ? new BookScenarioGenerator(Path.of("config")).generate(seed)
        : new SimulatorGenerator(Path.of("config")).generate(seed);
    scenario.writeTo(out);
    if (bootstrap != null) {
      if (phase == null) throw new IllegalArgumentException("--bootstrap requires --phase");
      publish(scenario, bootstrap, phase);
    } else if (phase != null) throw new IllegalArgumentException("--phase requires --bootstrap");
  }

  public static void publish(Scenario scenario, String bootstrap, String phase) throws Exception {
    publish(scenario, bootstrap, phase, null, null);
  }

  public static void publish(
      Scenario scenario, String bootstrap, String phase, String fundId, String asOfDate)
      throws Exception {
    if (!java.util.Set.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE").contains(phase))
      throw new IllegalArgumentException("Unknown phase " + phase);
    try (KafkaProducer<String, String> producer = producer(bootstrap)) {
      for (PublishEvent e : publishEvents(scenario, phase, fundId, asOfDate))
        producer.send(new ProducerRecord<>(e.topic(), e.key(), e.message()));
      producer.flush();
    }
  }

  public static List<PublishEvent> publishEvents(
      Scenario scenario, String phase, String fundId, String asOfDate) throws Exception {
    if (!java.util.Set.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE").contains(phase))
      throw new IllegalArgumentException("Unknown phase " + phase);
    ObjectMapper mapper = new ObjectMapper();
    List<PublishEvent> items = new ArrayList<>();
    var manifests =
        scenario.manifestsFor(phase).stream()
            .map(
                raw -> {
                  try {
                    return mapper.readTree(raw);
                  } catch (Exception e) {
                    throw new IllegalStateException(e);
                  }
                })
            .toList();
    java.util.Map<String, Integer> seqs = new java.util.HashMap<>();
    for (JsonNode m : manifests) seqs.put(m.path("batch_id").asText(), m.path("batch_seq").asInt());
    for (String raw : scenario.recordsFor(phase)) {
      JsonNode m = mapper.readTree(raw);
      if (selected(m, fundId, asOfDate))
        items.add(
            new PublishEvent(
                topic(m.path("source_id").asText()),
                key(m),
                raw,
                m.path("batch_id").asText(),
                seqs.getOrDefault(m.path("batch_id").asText(), 1),
                false));
    }
    for (JsonNode m : manifests)
      if (selected(m, fundId, asOfDate))
        items.add(
            new PublishEvent(
                "recon.control.v1",
                key(m),
                m.toString(),
                m.path("batch_id").asText(),
                m.path("batch_seq").asInt(),
                true));
    items.sort(
        Comparator.comparingInt((PublishEvent e) -> phase.equals("CORRECTIONS") ? -e.batchSeq() : 0)
            .thenComparing(
                e ->
                    ContentHash.sha256(
                        scenario.seed() + "|" + phase + "|" + e.topic() + "|" + e.message())));
    return List.copyOf(items);
  }

  /** Publishes at most recordLimit records for a batch; its manifest is sent only when complete. */
  public static void publishBatch(
      Scenario scenario, String bootstrap, String batchId, int recordLimit) throws Exception {
    if (recordLimit < 0) throw new IllegalArgumentException("recordLimit must be non-negative");
    ObjectMapper mapper = new ObjectMapper();
    List<String> batchRecords = new ArrayList<>();
    String manifest = null;
    for (String phase : List.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE")) {
      for (String raw : scenario.recordsFor(phase))
        if (mapper.readTree(raw).path("batch_id").asText().equals(batchId)) batchRecords.add(raw);
      for (String raw : scenario.manifestsFor(phase))
        if (mapper.readTree(raw).path("batch_id").asText().equals(batchId)) manifest = raw;
    }
    if (manifest == null) throw new IllegalArgumentException("Unknown batch id " + batchId);
    JsonNode m = mapper.readTree(manifest);
    String msgKey = key(m);
    int limit = Math.min(recordLimit, batchRecords.size());
    batchRecords.sort(
        Comparator.comparing(s -> ContentHash.sha256(scenario.seed() + "|batch|" + s)));
    try (KafkaProducer<String, String> producer = producer(bootstrap)) {
      for (int i = 0; i < limit; i++) {
        JsonNode r = mapper.readTree(batchRecords.get(i));
        producer.send(
            new ProducerRecord<>(topic(r.path("source_id").asText()), msgKey, batchRecords.get(i)));
      }
      if (limit == batchRecords.size())
        producer.send(new ProducerRecord<>("recon.control.v1", msgKey, manifest));
      producer.flush();
    }
  }

  private static KafkaProducer<String, String> producer(String bootstrap) {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    return new KafkaProducer<>(props);
  }

  public static String topic(String source) {
    return switch (source) {
      case "INT_POS" -> "recon.internal.positions.v1";
      case "INT_TRD" -> "recon.internal.trades.v1";
      case "INT_IBOR" -> "recon.internal.ibor.v1";
      case "ABOR" -> "recon.abor.v1";
      case "INT_CASH" -> "recon.internal.cash.v1";
      case "CUST_A", "CUST_B" -> "recon.custodian.statements.v1";
      case "PB_A", "PB_B" -> "recon.pb.statements.v1";
      default -> throw new IllegalArgumentException("Unknown source: " + source);
    };
  }

  private static String key(JsonNode message) {
    return message.path("fund_id").asText() + "|" + message.path("as_of_date").asText();
  }

  private static boolean selected(JsonNode m, String fund, String date) {
    return (fund == null || fund.equals(m.path("fund_id").asText()))
        && (date == null || date.equals(m.path("as_of_date").asText()));
  }

  public record PublishEvent(
      String topic, String key, String message, String batchId, int batchSeq, boolean manifest) {}
}
