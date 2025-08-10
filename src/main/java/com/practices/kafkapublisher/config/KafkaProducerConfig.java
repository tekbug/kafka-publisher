package com.practices.kafkapublisher.config;

import com.practices.kafkapublisher.record.EventRecord;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaProducerConfig {
  private final KafkaProducerConfigData configData;

  @Bean
  public ProducerFactory<String, EventRecord> producerFactory() {
    Map<String, Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, configData.getBootstrapServers());
    props.put(ProducerConfig.CLIENT_ID_CONFIG, configData.getClientId());
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EventRecordJsonSerializer.class);
    props.put(ProducerConfig.ACKS_CONFIG, configData.getAcks());
    props.put(ProducerConfig.RETRIES_CONFIG, configData.getRetries());
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, configData.getBatchSize());
    props.put(ProducerConfig.LINGER_MS_CONFIG, configData.getLingerMs());
    props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, configData.getBufferMemory());
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, configData.getCompressionType());
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, configData.isEnableIdempotence());
    props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, configData.getRequestTimeoutMs());
    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, configData.getDeliveryTimeoutMs());

    return new DefaultKafkaProducerFactory<>(props);
  }

  @Bean
  public KafkaTemplate<String, EventRecord> kafkaTemplate() {
    return new KafkaTemplate<>(producerFactory());
  }
}
