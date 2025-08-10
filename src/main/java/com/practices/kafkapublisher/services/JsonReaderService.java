package com.practices.kafkapublisher.services;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.practices.kafkapublisher.record.PhoneNumbers;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Objects;

import static java.util.stream.Collectors.toList;

@Service
@RequiredArgsConstructor
@Slf4j
public class JsonReaderService {

  private final ObjectMapper objectMapper;

  public List<String> readPhoneNumbers() throws IOException {
    try (InputStream inputStream = new ClassPathResource("kafka_public_tbl_staff_information.json").getInputStream()) {
      List<PhoneNumbers> phoneNumbers = objectMapper.readValue(inputStream, new TypeReference<>() {
      });
      return phoneNumbers.stream()
          .map(PhoneNumbers::phoneNumber)
          .filter(Objects::nonNull)
          .collect(toList());
    }
  }
}
