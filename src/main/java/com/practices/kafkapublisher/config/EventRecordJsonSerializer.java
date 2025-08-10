package com.practices.kafkapublisher.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.practices.kafkapublisher.record.EventRecord;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

@RequiredArgsConstructor
@Slf4j
public class EventRecordJsonSerializer implements Serializer<EventRecord> {

  private final ObjectMapper objectMapper = new ObjectMapper()
      .registerModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false)
      .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    Serializer.super.configure(configs, isKey);
  }

  @Override
  public byte[] serialize(String topic, EventRecord data) {
    if (data == null) {
      log.warn("Null data received for serialization on topic: {}", topic);
      return null;
    }

    try {
      byte[] serialized = objectMapper.writeValueAsBytes(data);
      log.debug("Successfully serialized EventRecord for topic: {}", topic);
      return serialized;
    } catch (JsonProcessingException e) {
      log.error("Error serializing EventRecord for topic: {}", topic, e);
      throw new SerializationException("Error serializing EventRecord", e);
    }
  }

  @Override
  public byte[] serialize(String topic, Headers headers, EventRecord data) {
    return Serializer.super.serialize(topic, headers, data);
  }

  @Override
  public void close() {
    Serializer.super.close();
  }
}
