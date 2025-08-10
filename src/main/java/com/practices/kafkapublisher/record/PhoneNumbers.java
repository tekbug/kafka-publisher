package com.practices.kafkapublisher.record;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Builder;

@Builder
public record PhoneNumbers(@JsonProperty("work_phone") String phoneNumber) {
}
