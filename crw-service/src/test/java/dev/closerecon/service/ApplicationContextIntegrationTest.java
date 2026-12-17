package dev.closerecon.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
@Import(TestcontainersConfiguration.class)
@ActiveProfiles("test")
class ApplicationContextIntegrationTest {
  @Autowired JdbcTemplate jdbc;
  @Autowired org.springframework.transaction.PlatformTransactionManager transactionManager;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired KafkaContainer KAFKA;

  @BeforeEach
  void resetDatabase() {
    TestDb.reset(jdbc, transactionManager);
  }

  @Test
  void contextLoadsFlywayV1AndCreatesTopics() throws Exception {
    assertThat(
            jdbc.queryForObject(
                "select count(*) from flyway_schema_history where version='1' and success=true",
                Integer.class))
        .isEqualTo(1);
    for (String table :
        List.of(
            "security",
            "security_xref",
            "fx_rate",
            "staging_position",
            "batch_manifest",
            "recon_run",
            "close_version",
            "audit_event",
            "outbox"))
      assertThat(
              jdbc.queryForObject(
                  "select to_regclass(?) is not null", Boolean.class, "public." + table))
          .as(table)
          .isTrue();
    Properties adminProperties = new Properties();
    adminProperties.put("bootstrap.servers", KAFKA.getBootstrapServers());
    try (var admin = AdminClient.create(adminProperties)) {
      assertThat(admin.listTopics().names().get())
          .containsExactlyInAnyOrder(
              "recon.internal.positions.v1",
              "recon.internal.trades.v1",
              "recon.internal.cash.v1",
              "recon.custodian.statements.v1",
              "recon.pb.statements.v1",
              "recon.control.v1",
              "recon.events.v1",
              "recon.internal.positions.v1.DLT",
              "recon.internal.trades.v1.DLT",
              "recon.internal.cash.v1.DLT",
              "recon.custodian.statements.v1.DLT",
              "recon.pb.statements.v1.DLT",
              "recon.control.v1.DLT");
    }
  }

  @Test
  void internalPositionsTopicRoundTrips() {
    String topic = "recon.internal.positions.v1",
        key = UUID.randomUUID().toString(),
        value = "synthetic-round-trip";
    kafka.send(topic, key, value).join();
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "roundtrip-" + key);
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    try (var consumer = new KafkaConsumer<String, String>(p)) {
      consumer.subscribe(List.of(topic));
      long until = System.nanoTime() + Duration.ofSeconds(15).toNanos();
      boolean found = false;
      while (System.nanoTime() < until && !found)
        for (var rec : consumer.poll(Duration.ofMillis(250)).records(topic))
          if (key.equals(rec.key()) && value.equals(rec.value())) {
            found = true;
            break;
          }
      assertThat(found).isTrue();
    }
  }
}
