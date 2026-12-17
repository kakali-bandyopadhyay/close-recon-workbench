package dev.closerecon.service.ingest;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class CutoffScheduler {
  private final IngestStateService ingest;
  private final int lookbackDays;

  public CutoffScheduler(
      IngestStateService ingest, @Value("${crw.ingest.cutoff-lookback-days:5}") int lookbackDays) {
    this.ingest = ingest;
    this.lookbackDays = lookbackDays;
  }

  @Scheduled(fixedDelayString = "${crw.ingest.cutoff-poll:PT30S}")
  public void poll() {
    ingest.evaluateCutoffs(lookbackDays);
  }
}
