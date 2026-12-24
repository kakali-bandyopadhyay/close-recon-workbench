package dev.closerecon.service.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.simulator.gen.Scenario;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import dev.closerecon.simulator.gen.BookScenarioGenerator;
import dev.closerecon.core.lots.ReliefMethod;
import jakarta.validation.Validation;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SimulatorEnvelopeConformanceTest {
  private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();

  @Test
  void t8EveryGeneratedEnvelopePassesFeedValidation() throws Exception {
    var fundSources =
        List.of(
            new IngestConfiguration.FundSources("EQUITY_LS", "22:00", Map.of()),
            new IngestConfiguration.FundSources("GLOBAL_MACRO", "22:15", Map.of()),
            new IngestConfiguration.FundSources("CREDIT", "22:30", Map.of()));
    var expected = new IngestConfiguration.ExpectedSources(fundSources);
    var calendar =
        new BusinessCalendar(List.of(LocalDate.parse("2026-12-25"), LocalDate.parse("2027-01-01")));
    try (var factory = Validation.buildDefaultValidatorFactory()) {
      FeedValidator validator =
          new FeedValidator(mapper, factory.getValidator(), calendar, expected);
      Scenario scenario = new SimulatorGenerator(Path.of("..", "config")).generate(42);
      for (String phase : List.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE"))
        for (String raw : scenario.recordsFor(phase)) {
          JsonNode message = mapper.readTree(raw);
          String source = message.path("source_id").asText();
          String topic =
              switch (source) {
                case "INT_POS" -> "recon.internal.positions.v1";
                case "INT_TRD" -> "recon.internal.trades.v1";
                case "INT_CASH" -> "recon.internal.cash.v1";
                case "CUST_A", "CUST_B" -> "recon.custodian.statements.v1";
                default -> "recon.pb.statements.v1";
              };
          try {
            validator.parse(topic, raw);
          } catch (InvalidMessageException e) {
            throw new AssertionError("invalid generated record " + message, e);
          }
        }
      for (String phase : List.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE"))
        for (String raw : scenario.manifestsFor(phase)) validator.parseManifest(raw);
      assertThat(scenario.records()).isNotEmpty();
      assertThat(scenario.manifests()).isNotEmpty();
    }
  }

  @Test
  void bookScenarioEnvelopesAndManifestsPassFeedValidation() throws Exception {
    var funds = List.of("EQUITY_LS", "GLOBAL_MACRO", "CREDIT").stream()
        .map(fund -> new IngestConfiguration.FundSources(fund, "22:00", "21:00",
            new IngestConfiguration.ReliefMethods(ReliefMethod.FIFO, ReliefMethod.FIFO, List.of()),
            Map.of("R4", List.of("INT_POS", "INT_TRD", "INT_IBOR", "ABOR"),
                "R5", List.of("INT_TRD", "INT_IBOR", "ABOR"))))
        .toList();
    var expected = new IngestConfiguration.ExpectedSources(funds);
    var calendar = new BusinessCalendar(List.of(LocalDate.parse("2026-12-25"), LocalDate.parse("2027-01-01")));
    try (var factory = Validation.buildDefaultValidatorFactory()) {
      FeedValidator validator = new FeedValidator(mapper, factory.getValidator(), calendar, expected);
      Scenario scenario = new BookScenarioGenerator(Path.of("..", "config")).generate(42);
      for (String phase : List.of("BASE", "LATE")) for (String raw : scenario.recordsFor(phase)) {
        JsonNode message = mapper.readTree(raw);
        String topic = switch (message.path("source_id").asText()) {
          case "INT_POS" -> "recon.internal.positions.v1";
          case "INT_TRD" -> "recon.internal.trades.v1";
          case "INT_IBOR" -> "recon.internal.ibor.v1";
          case "ABOR" -> "recon.abor.v1";
          default -> throw new AssertionError("Unexpected book source " + message.path("source_id"));
        };
        try { validator.parse(topic, raw); }
        catch (InvalidMessageException e) { throw new AssertionError("invalid book record " + message, e); }
      }
      for (String raw : scenario.manifests()) validator.parseManifest(raw);
      for (String raw : scenario.lateManifests()) validator.parseManifest(raw);
      assertThat(scenario.records()).isNotEmpty();
      assertThat(scenario.late()).isNotEmpty();
    }
  }
}
