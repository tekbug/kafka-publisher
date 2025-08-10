package com.practices.kafkapublisher.controller;

import com.practices.kafkapublisher.services.KafkaPublishService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@RestController
@RequestMapping("publish")
@RequiredArgsConstructor
public class PublisherController {

  private final KafkaPublishService kafkaPublishService;
  private final ExecutorService executorService = Executors.newFixedThreadPool(100);

  @PostMapping
  public ResponseEntity<String> publish(@RequestParam(defaultValue = "1000") int count) {
    List<CompletableFuture<Void>> futures = new ArrayList<>();

    for (int i = 0; i < count; i++) {
      CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
        try {
          kafkaPublishService.publishRandomEvent();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }, executorService);
      futures.add(future);
    }

    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    return ResponseEntity.ok("Publishing " + count + " events");
  }
}
