package com.practices.kafkapublisher.services;

import com.practices.kafkapublisher.config.KafkaProducerConfigData;
import com.practices.kafkapublisher.record.EventRecord;
import com.practices.kafkapublisher.record.InfoList;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaPublishService {

  private final KafkaTemplate<String, EventRecord> kafkaTemplate;
  private final KafkaEventGeneratorService eventGeneratorService;
  private final KafkaProducerConfigData configData;
  private final MeterRegistry meterRegistry;

  public void publishRandomEvent() throws IOException {
    log.info("Publishing random event");
    InfoList infoList = eventGeneratorService.generateInfoList();
    EventRecord eventRecord = new EventRecord(new ArrayList<>(List.of(infoList)));
    publishEvent(eventRecord);
  }

  public void publishRandomEventInBatch() throws IOException {
    log.info("Publishing random event in batches");
    List<InfoList> infoLists = eventGeneratorService.generateInfoListInBatch(100);
    EventRecord eventRecord = new EventRecord(new ArrayList<>(infoLists));
    publishEvent(eventRecord);
  }

  public void publishEvent(EventRecord publishedEvent) throws IOException {
    log.info("Publishing event with orderId: {} and reasonTypeId: {}",
        publishedEvent.infoLists().get(0).getOrderId(), publishedEvent.infoLists().get(0).getReasonTypeId());

    CompletableFuture<SendResult<String, EventRecord>> future = kafkaTemplate.send(
        configData.getTopic(), publishedEvent.infoLists().get(0).getOrderId(), publishedEvent);
    future.whenComplete((result, throwable) -> {
      if (throwable == null) {
        log.info("Event sent successfully: topic={}, partition={}, offset={}",
            result.getRecordMetadata().topic(),
            result.getRecordMetadata().partition(),
            result.getRecordMetadata().offset());
        Counter sucessCounter = meterRegistry.counter("events.published.success");
        sucessCounter.increment();
        log.info("This much event is successfully published: {}", sucessCounter.count());
      } else {
        log.error("Error sending event", throwable);
        Counter errorCounter = meterRegistry.counter("events.published.failure");
        errorCounter.increment();
        log.info("This much event is failure: {}", errorCounter.count());
      }
    });
  }
}
