package dev.closerecon.service.ingest;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration(proxyBeanMethods = false)
@EnableKafka
public class IngestKafkaConfiguration {
  @Bean
  CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafka, MeterRegistry meters) {
    DeadLetterPublishingRecoverer recoverer =
        new DeadLetterPublishingRecoverer(
            kafka,
            (record, exception) -> {
              String source = sourceTag(record.topic(), record.value());
              meters.counter("crw.ingest.messages", "source", source, "outcome", "dlt").increment();
              return new TopicPartition(record.topic() + ".DLT", record.partition());
            });
    DefaultErrorHandler handler =
        new DefaultErrorHandler(recoverer, new ExponentialBackOffWithMaxRetries(3));
    handler.setClassifications(
        Map.of(
            TransientDataAccessException.class, true, RecoverableDataAccessException.class, true),
        false);
    handler.addNotRetryableExceptions(InvalidMessageException.class);
    handler.setCommitRecovered(true);
    return handler;
  }

  @Bean
  ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
      org.springframework.kafka.core.ConsumerFactory<String, String> consumers,
      CommonErrorHandler errorHandler,
      @Value("${spring.kafka.listener.auto-startup:true}") boolean autoStartup) {
    var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
    factory.setConsumerFactory(consumers);
    factory.setCommonErrorHandler(errorHandler);
    factory.setConcurrency(3);
    factory.setAutoStartup(autoStartup);
    factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
    return factory;
  }

  static String sourceTag(String topic, Object value) {
    if (value instanceof String s)
      try {
        var n = com.fasterxml.jackson.databind.json.JsonMapper.builder().build().readTree(s);
        if (n.path("source_id").isTextual()) return n.path("source_id").asText();
      } catch (Exception ignored) {
      }
    return topic;
  }
}
