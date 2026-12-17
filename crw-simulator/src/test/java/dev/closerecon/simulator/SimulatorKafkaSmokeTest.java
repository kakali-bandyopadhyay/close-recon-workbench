package dev.closerecon.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class SimulatorKafkaSmokeTest {
  @Container
  static final KafkaContainer kafka =
      new KafkaContainer(DockerImageName.parse("apache/kafka:4.4.0"));

  private static final List<String> TOPICS =
      List.of(
          "recon.internal.positions.v1",
          "recon.internal.trades.v1",
          "recon.internal.cash.v1",
          "recon.custodian.statements.v1",
          "recon.pb.statements.v1",
          "recon.control.v1");

  @Test
  void t7BasePublishRoundTripsRecordsAndManifestsByTopic() throws Exception {
    var scenario =
        new dev.closerecon.simulator.gen.SimulatorGenerator(java.nio.file.Path.of("..", "config"))
            .generate(42);
    String date = "2026-12-23", fund = "EQUITY_LS";
    ObjectMapper mapper = new ObjectMapper();
    Map<String, Long> expected = new java.util.HashMap<>();
    for (String raw : scenario.records()) {
      JsonNode m = mapper.readTree(raw);
      if (fund.equals(m.path("fund_id").asText()) && date.equals(m.path("as_of_date").asText()))
        expected.merge(topic(m.path("source_id").asText()), 1L, Long::sum);
    }
    long manifestCount =
        scenario.manifests().stream()
            .map(
                raw -> {
                  try {
                    return mapper.readTree(raw);
                  } catch (Exception e) {
                    throw new IllegalStateException(e);
                  }
                })
            .filter(
                m ->
                    fund.equals(m.path("fund_id").asText())
                        && date.equals(m.path("as_of_date").asText()))
            .count();
    expected.put("recon.control.v1", manifestCount);
    SimulatorApplication.publish(scenario, kafka.getBootstrapServers(), "BASE", fund, date);
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "sim-smoke-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    Map<String, Long> actual = new java.util.HashMap<>();
    long total = expected.values().stream().mapToLong(Long::longValue).sum();
    long seen = 0, deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
      consumer.subscribe(TOPICS);
      while (seen < total && System.nanoTime() < deadline) {
        var batch = consumer.poll(Duration.ofMillis(500));
        for (var r : batch) {
          actual.merge(r.topic(), 1L, Long::sum);
          seen++;
        }
      }
    }
    assertThat(seen).isEqualTo(total);
    assertThat(actual).isEqualTo(expected);
    String correctionBatch =
        mapper.readTree(scenario.correctionManifests().get(1)).path("batch_id").asText();
    SimulatorApplication.publishBatch(scenario, kafka.getBootstrapServers(), correctionBatch, 1);
    Properties partialProps = new Properties();
    partialProps.putAll(p);
    partialProps.put(ConsumerConfig.GROUP_ID_CONFIG, "partial-smoke-" + UUID.randomUUID());
    int partialRecords = 0, partialManifests = 0;
    long partialDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(partialProps)) {
      consumer.subscribe(TOPICS);
      while (System.nanoTime() < partialDeadline && partialRecords == 0) {
        for (var r : consumer.poll(Duration.ofMillis(500))) {
          JsonNode m = mapper.readTree(r.value());
          if (correctionBatch.equals(m.path("batch_id").asText())) {
            if (r.topic().equals("recon.control.v1")) partialManifests++;
            else partialRecords++;
          }
        }
      }
    }
    assertThat(partialRecords).isEqualTo(1);
    assertThat(partialManifests).isZero();
  }

  private static String topic(String s) {
    return switch (s) {
      case "INT_POS" -> "recon.internal.positions.v1";
      case "INT_TRD" -> "recon.internal.trades.v1";
      case "INT_CASH" -> "recon.internal.cash.v1";
      case "CUST_A", "CUST_B" -> "recon.custodian.statements.v1";
      default -> "recon.pb.statements.v1";
    };
  }
}
