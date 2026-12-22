package dev.closerecon.service.ingest;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class IngestListeners {
  private final IngestStateService ingest;

  public IngestListeners(IngestStateService ingest) {
    this.ingest = ingest;
  }

  @KafkaListener(
      topics = "recon.internal.positions.v1",
      groupId = "crw-ingest-positions",
      concurrency = "3")
  public void positions(ConsumerRecord<String, String> r, Acknowledgment a) {
    feed(r, a);
  }

  @KafkaListener(
      topics = "recon.internal.trades.v1",
      groupId = "crw-ingest-trades",
      concurrency = "3")
  public void trades(ConsumerRecord<String, String> r, Acknowledgment a) {
    feed(r, a);
  }

  @KafkaListener(topics = "recon.internal.cash.v1", groupId = "crw-ingest-cash", concurrency = "3")
  public void internalCash(ConsumerRecord<String, String> r, Acknowledgment a) {
    feed(r, a);
  }

  @KafkaListener(topics = "recon.internal.ibor.v1", groupId = "crw-ingest-ibor", concurrency = "3")
  public void internalIbor(ConsumerRecord<String, String> r, Acknowledgment a) { feed(r, a); }

  @KafkaListener(topics = "recon.abor.v1", groupId = "crw-ingest-abor", concurrency = "3")
  public void abor(ConsumerRecord<String, String> r, Acknowledgment a) { feed(r, a); }

  @KafkaListener(
      topics = "recon.custodian.statements.v1",
      groupId = "crw-ingest-custodian",
      concurrency = "3")
  public void custodian(ConsumerRecord<String, String> r, Acknowledgment a) {
    feed(r, a);
  }

  @KafkaListener(
      topics = "recon.pb.statements.v1",
      groupId = "crw-ingest-prime-broker",
      concurrency = "3")
  public void primeBroker(ConsumerRecord<String, String> r, Acknowledgment a) {
    feed(r, a);
  }

  @KafkaListener(topics = "recon.control.v1", groupId = "crw-ingest-control", concurrency = "3")
  public void control(ConsumerRecord<String, String> r, Acknowledgment a) {
    ingest.acceptManifest(r.value());
    a.acknowledge();
  }

  private void feed(ConsumerRecord<String, String> r, Acknowledgment a) {
    ingest.acceptFeed(r.topic(), r.partition(), r.offset(), r.value());
    a.acknowledge();
  }
}
