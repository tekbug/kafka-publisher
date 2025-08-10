package com.practices.kafkapublisher.record;

import lombok.Builder;
import java.util.ArrayList;

@Builder
public record EventRecord(ArrayList<InfoList> infoLists) {
}
