package dev.closerecon.service.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.lots.ReliefMethod;
import java.io.InputStream;
import java.time.Clock;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;
import org.springframework.core.io.Resource;

@Configuration(proxyBeanMethods = false)
public class IngestConfiguration {
  @Bean
  @ConditionalOnMissingBean
  Clock ingestClock() {
    return Clock.systemUTC();
  }

  /**
   * Spring Boot 4 auto-configures Jackson 3 (tools.jackson) only; this project uses Jackson 2
   * (com.fasterxml), so provide its ObjectMapper here; findAndRegisterModules() picks up
   * jackson-datatype-jsr310 (already on the classpath) for Instant.
   */
  @Bean
  @ConditionalOnMissingBean(ObjectMapper.class)
  ObjectMapper ingestObjectMapper() {
    return new ObjectMapper().findAndRegisterModules();
  }

  @Bean
  BusinessCalendar businessCalendar(ResourceLoader loader) throws Exception {
    try (InputStream in = loader.getResource("classpath:config/holidays.yml").getInputStream()) {
      return BusinessCalendar.fromYaml(in);
    }
  }

  @Bean
  ExpectedSources expectedSources(ResourceLoader loader) throws Exception {
    ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
    try (InputStream in =
        loader.getResource("classpath:config/expected-sources.yml").getInputStream()) {
      ExpectedSources expected = yaml.readValue(in, ExpectedSources.class);
      expected.validateBooksConfiguration();
      return expected;
    }
  }

  public record ExpectedSources(List<FundSources> funds) {
    public ExpectedSources {
      funds = List.copyOf(funds);
    }

    public void validateBooksConfiguration() {
      for (FundSources fund : funds) {
        if (!fund.reconTypes().containsKey("R4") && !fund.reconTypes().containsKey("R5")) continue;
        if (fund.aborTradeCutoffUtc() == null || fund.aborTradeCutoffUtc().isBlank())
          throw new IllegalArgumentException("Fund " + fund.fundId() + " requires aborTradeCutoffUtc for R4/R5");
        if (fund.reliefMethods() == null || fund.reliefMethods().ibor() == null
            || fund.reliefMethods().abor() == null || fund.reliefMethods().overrides() == null)
          throw new IllegalArgumentException("Fund " + fund.fundId() + " requires reliefMethods.ibor, reliefMethods.abor and reliefMethods.overrides for R4/R5");
        for (ReliefOverride override : fund.reliefMethods().overrides()) {
          if (override.security() == null || override.security().isBlank()
              || (override.ibor() == null && override.abor() == null))
            throw new IllegalArgumentException("Fund " + fund.fundId() + " has an invalid relief-method override");
        }
      }
    }

    public FundSources fund(String id) {
      return funds.stream().filter(f -> f.fundId().equals(id)).findFirst().orElse(null);
    }
  }

  public record FundSources(
      String fundId,
      String cutoffUtc,
      String aborTradeCutoffUtc,
      ReliefMethods reliefMethods,
      Map<String, List<String>> reconTypes) {
    public FundSources(String fundId, String cutoffUtc, Map<String, List<String>> reconTypes) {
      this(fundId, cutoffUtc, null, null, reconTypes);
    }

    public LocalTime cutoff() {
      return LocalTime.parse(cutoffUtc);
    }

    public LocalTime aborTradeCutoff() {
      if (aborTradeCutoffUtc == null || aborTradeCutoffUtc.isBlank())
        throw new IllegalStateException("Missing aborTradeCutoffUtc for fund " + fundId);
      return LocalTime.parse(aborTradeCutoffUtc);
    }
  }

  public record ReliefMethods(
      ReliefMethod ibor, ReliefMethod abor, List<ReliefOverride> overrides) {}

  public record ReliefOverride(String security, ReliefMethod ibor, ReliefMethod abor) {}
}
