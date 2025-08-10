package com.practices.kafkapublisher.config;

import jakarta.annotation.PostConstruct;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.util.List;
import java.util.Random;

@Configuration
@ConfigurationProperties(prefix = "transaction-config")
@Data
@Slf4j
public class TransactionConfig {

  private MultiValueMap<String, String> entries = new LinkedMultiValueMap<>();

  @PostConstruct
  public void init() {
    MultiValueMap<String, String> normalizedMapKeys = new LinkedMultiValueMap<>();
    entries.forEach((key, valueList) ->
        normalizedMapKeys.put(key.toUpperCase(), valueList));
    this.entries = normalizedMapKeys;
    log.info("Correctly populated transaction config data: {}", normalizedMapKeys);
  }

  private final Random random = new Random();

  public String getRandomReasonTypeId() {
    String category = getRandomCategory();
    return getRandomReasonTypeId(category);
  }

  public String getRandomCategory() {
    if (entries.isEmpty()) {
      return null;
    }

    String[] categories = entries.keySet().toArray(new String[0]);
    return categories[random.nextInt(categories.length)];
  }

  public String getRandomReasonTypeId(String category) {
    if (category == null || category.isEmpty()) {
      return null;
    }

    List<String> values = entries.get(category.toUpperCase());

    if (values == null || values.isEmpty()) {
      return null;
    }

    return values.get(random.nextInt(values.size()));
  }
}
