package com.practices.kafkapublisher.scheduler;

import com.practices.kafkapublisher.services.KafkaPublishService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
@EnableScheduling
@RequiredArgsConstructor
@Slf4j
public class EventPublisherScheduler {
  private final KafkaPublishService kafkaPublishService;

  @Scheduled(fixedRate = 1000)
  public void publish() throws IOException {
    log.info("Publishing events in a scheduled manner...");
    ExecutorService executor = Executors.newFixedThreadPool(50);
    List<CompletableFuture<Void>> futures = new ArrayList<>();

    for (int i = 0; i < 200; i++) {
      CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
        try {
          kafkaPublishService.publishRandomEvent();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }, executor);
      futures.add(future);
    }
    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
  }
}
