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
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.testcontainers.postgresql.PostgreSQLContainer;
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
  @Autowired PostgreSQLContainer POSTGRES;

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
            "staging_ibor_lot",
            "staging_abor_lot",
            "staging_ibor_valuation",
            "staging_abor_position",
            "valuation_bridge",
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
            "recon.internal.ibor.v1",
            "recon.abor.v1",
              "recon.custodian.statements.v1",
              "recon.pb.statements.v1",
              "recon.control.v1",
              "recon.events.v1",
              "recon.internal.positions.v1.DLT",
              "recon.internal.trades.v1.DLT",
              "recon.internal.cash.v1.DLT",
              "recon.internal.ibor.v1.DLT",
              "recon.abor.v1.DLT",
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

  @Test
  void v7LeavesAnExistingBreakDetailsObjectUnchanged() throws Exception {
    String schema = "legacy_break_v7_check";
    Flyway beforeV7 = Flyway.configure()
        .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
        .schemas(schema)
        .defaultSchema(schema)
        .locations("classpath:db/migration")
        .target(MigrationVersion.fromVersion("6"))
        .load();
    beforeV7.migrate();
    String runId = "a".repeat(64);
    try (var connection = java.sql.DriverManager.getConnection(
            POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var statement = connection.createStatement()) {
      statement.execute("SET search_path TO " + schema);
      statement.execute("INSERT INTO recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,"
          + "fx_snapshot_id,calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,matcher_build_id,"
          + "input_digest,git_commit) "
          + "VALUES ('" + runId + "','CREDIT','R1','2026-12-28','COMPLETE','" + "b".repeat(64) + "','"
          + "c".repeat(64) + "','" + "d".repeat(64) + "','" + "e".repeat(64) + "','" + "f".repeat(64)
          + "','" + "1".repeat(64) + "','" + "2".repeat(64) + "','" + "3".repeat(48) + "')");
      statement.execute("INSERT INTO break(id,run_id,break_key,reason_code,fund_id,recon_type,as_of_date,details) VALUES "
          + "('00000000-0000-0000-0000-000000000001','" + runId + "','" + "9".repeat(64)
          + "','MISSING_EXTERNAL','CREDIT','R1','2026-12-28','{}'::jsonb)");
    }
    Flyway.configure()
        .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
        .schemas(schema)
        .defaultSchema(schema)
        .locations("classpath:db/migration")
        .load()
        .migrate();
    try (var connection = java.sql.DriverManager.getConnection(
            POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT details::text FROM " + schema + ".break")) {
      assertThat(rows.next()).isTrue();
      assertThat(rows.getString(1)).isEqualTo("{}");
    }
  }
}
