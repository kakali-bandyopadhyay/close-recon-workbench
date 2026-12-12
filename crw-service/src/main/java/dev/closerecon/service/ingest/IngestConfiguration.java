package dev.closerecon.service.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.closerecon.core.calendar.BusinessCalendar;
import java.io.InputStream;
import java.time.LocalTime;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class IngestConfiguration {
    @Bean @ConditionalOnMissingBean Clock ingestClock(){return Clock.systemUTC();}
    /** Spring Boot 4 auto-configures Jackson 3 (tools.jackson) only; this project uses Jackson 2 (com.fasterxml), so provide its ObjectMapper here; findAndRegisterModules() picks up jackson-datatype-jsr310 (already on the classpath) for Instant. */
    @Bean @ConditionalOnMissingBean(ObjectMapper.class) ObjectMapper ingestObjectMapper(){return new ObjectMapper().findAndRegisterModules();}
    @Bean BusinessCalendar businessCalendar(ResourceLoader loader) throws Exception {
        try (InputStream in=loader.getResource("classpath:config/holidays.yml").getInputStream()) {
            return BusinessCalendar.fromYaml(in);
        }
    }
    @Bean ExpectedSources expectedSources(ResourceLoader loader) throws Exception {
        ObjectMapper yaml=new ObjectMapper(new YAMLFactory());
        try (InputStream in=loader.getResource("classpath:config/expected-sources.yml").getInputStream()) {
            return yaml.readValue(in,ExpectedSources.class);
        }
    }
    public record ExpectedSources(List<FundSources> funds) {
        public FundSources fund(String id) { return funds.stream().filter(f->f.fundId().equals(id)).findFirst().orElse(null); }
    }
    public record FundSources(String fundId,String cutoffUtc,Map<String,List<String>> reconTypes) {
        public LocalTime cutoff() { return LocalTime.parse(cutoffUtc); }
    }
}
