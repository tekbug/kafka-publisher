package com.practices.kafkapublisher.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "kafka-producer-conf")
@Data
public class KafkaProducerConfigData {
  private String bootstrapServers;
  private String topic;
  private String clientId;
  private String acks;
  private int retries;
  private int batchSize;
  private int lingerMs;
  private long bufferMemory;
  private String compressionType;
  private boolean enableIdempotence;
  private int requestTimeoutMs;
  private int deliveryTimeoutMs;
}
