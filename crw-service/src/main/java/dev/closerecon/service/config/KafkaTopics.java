package dev.closerecon.service.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopics {
  private NewTopic topic(String name) {
    return TopicBuilder.name(name).partitions(6).replicas(1).build();
  }

  @Bean
  NewTopic internalPositionsTopic() {
    return topic("recon.internal.positions.v1");
  }

  @Bean
  NewTopic internalTradesTopic() {
    return topic("recon.internal.trades.v1");
  }

  @Bean
  NewTopic internalCashTopic() {
    return topic("recon.internal.cash.v1");
  }

  @Bean
  NewTopic internalIborTopic() { return topic("recon.internal.ibor.v1"); }

  @Bean
  NewTopic aborTopic() { return topic("recon.abor.v1"); }

  @Bean
  NewTopic custodianStatementsTopic() {
    return topic("recon.custodian.statements.v1");
  }

  @Bean
  NewTopic pbStatementsTopic() {
    return topic("recon.pb.statements.v1");
  }

  @Bean
  NewTopic reconControlTopic() {
    return topic("recon.control.v1");
  }

  @Bean
  NewTopic reconEventsTopic() {
    return topic("recon.events.v1");
  }

  @Bean
  NewTopic internalPositionsDlt() {
    return topic("recon.internal.positions.v1.DLT");
  }

  @Bean
  NewTopic internalTradesDlt() {
    return topic("recon.internal.trades.v1.DLT");
  }

  @Bean
  NewTopic internalCashDlt() {
    return topic("recon.internal.cash.v1.DLT");
  }

  @Bean
  NewTopic internalIborDlt() { return topic("recon.internal.ibor.v1.DLT"); }

  @Bean
  NewTopic aborDlt() { return topic("recon.abor.v1.DLT"); }

  @Bean
  NewTopic custodianStatementsDlt() {
    return topic("recon.custodian.statements.v1.DLT");
  }

  @Bean
  NewTopic pbStatementsDlt() {
    return topic("recon.pb.statements.v1.DLT");
  }

  @Bean
  NewTopic reconControlDlt() {
    return topic("recon.control.v1.DLT");
  }
}
