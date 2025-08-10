package com.practices.kafkapublisher.services;

import com.practices.kafkapublisher.config.TransactionConfig;
import com.practices.kafkapublisher.record.InfoList;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaEventGeneratorService {
  private final TransactionConfig transactionConfig;
  private final JsonReaderService jsonReaderService;
  private final Random random = new Random();
  private final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

  public List<InfoList> generateInfoListInBatch(int batchSize) throws IOException {
    List<InfoList> infoLists = new ArrayList<>();
    for (int i = 0; i < batchSize; i++) {
      infoLists.add(generateInfoList());
    }
    return infoLists;
  }

  public InfoList generateInfoList() throws IOException {
    log.info("Getting transaction configuration size: {}", transactionConfig.getEntries().size());
    log.info("Available fund movement categories: {}", transactionConfig.getEntries().keySet());

    String category = transactionConfig.getRandomCategory();
    log.info("Random category: {}", category);
    String reasonTypeId = transactionConfig.getRandomReasonTypeId(category);
    log.info("Reason type ID: {}", reasonTypeId);

    return InfoList.builder()
        .creNetType(generateRandomString(5))
        .completedReason(generateRandomString(10))
        .reasonTypeName(category)
        .primaryPartyIdentifierType(generateRandomString(8))
        .reason(generateRandomString(15))
        .creditPartyAccount(generateRandomAccountNumber())
        .orderId(UUID.randomUUID().toString().substring(0, 8).toUpperCase().replace("-", ""))
        .channel(generateRandomChannel())
        .creditPartyMnemonic(generateRandomString(10))
        .discountAmount(String.valueOf(random.nextInt(10000)))
        .creNetId(generateRandomString(8))
        .transInitateTime(getCurrentDateTime())
        .receiverId(generateRandomString(10))
        .procState(generateRandomString(5))
        .beginTime(getCurrentDateTime())
        .txnApproverIdentityType(generateRandomString(8))
        .initiatorMnemonic(generateRandomString(10))
        .originalConversationId(UUID.randomUUID().toString().substring(0, 10).replace("-", ""))
        .transStatus(generateRandomTransactionStatus())
        .serviceIndex(String.valueOf(random.nextInt(100)))
        .requesterId(generateRandomString(10))
        .accessDeviceTillId(generateRandomString(8))
        .languageCode(generateRandomLanguageCode())
        .params(generateRandomString(20))
        .txnApproverIdentityId(generateRandomString(10))
        .initiatingDeviceType(generateRandomDeviceType())
        .accountUnitType(generateRandomString(5))
        .receiverType(generateRandomString(8))
        .initiatorOrgShortCode(generateRandomShortCode())
        .thirdPartyReqTime(getCurrentDateTime())
        .txnApproverPublicName(generateRandomString(15))
        .receivingTimeFromPartnerSP(getCurrentDateTime())
        .receiverMnemonic(generateRandomString(10))
        .sendingTimeToPartnerSP(getCurrentDateTime())
        .requesterIdentifierType(generateRandomString(8))
        .txnApproverOwnedIdentityType(generateRandomString(8))
        .serviceCode(generateRandomString(6))
        .lastUpdate(getCurrentDateTime())
        .eventSource(generateRandomString(10))
        .reserve10(generateRandomString(10))
        .linkedBpmFlowOrderId(UUID.randomUUID().toString().substring(0, 10).replace("-", ""))
        .reserve14(generateRandomString(10))
        .requestAmount(String.valueOf(random.nextInt(1000000)))
        .reserve13(generateRandomString(10))
        .txnTypeId(generateRandomString(8))
        .reserve12(generateRandomString(10))
        .reserve11(generateRandomString(10))
        .ordRemark(generateRandomString(20))
        .debitPartyIdentifier(generateRandomPhoneNumberOutOfTable())
        .requesterMnemonic(generateRandomString(10))
        .originalOrderId(UUID.randomUUID().toString())
        .txnApproverUsername(generateRandomString(10))
        .commission(String.valueOf(random.nextInt(1000)))
        .currency(generateRandomCurrency())
        .requestCurrency(generateRandomCurrency())
        .productIndex(String.valueOf(random.nextInt(10)))
        .linkedOrderCreateTime(getCurrentDateTime())
        .actualAmount(String.valueOf(random.nextInt(100000)))
        .errorMessage(generateRandomString(15))
        .reserve20(generateRandomString(10))
        .commandId(generateRandomCommandId())
        .creditAccountType(generateRandomString(8))
        .primaryPartyId(generateRandomString(10))
        .reserve18(generateRandomString(10))
        .reserve17(generateRandomString(10))
        .reserve16(generateRandomString(10))
        .reserve15(generateRandomString(10))
        .createTime(getCurrentDateTime())
        .receiverIdentifierType(generateRandomString(8))
        .primaryPartyMnemonic(generateRandomString(10))
        .reserve19(generateRandomString(10))
        .businessCategory(generateRandomString(10))
        .debitPartyMnemonic(generateRandomString(10))
        .checkerId(generateRandomString(10))
        .endTime(getCurrentDateTime())
        .accessPointReqTime(getCurrentDateTime())
        .primaryPartyType(generateRandomString(8))
        .creditPartyType(generateRandomString(8))
        .linkedOrderEndTime(getCurrentDateTime())
        .fee(String.valueOf(random.nextInt(1000)))
        .txnRemark(generateRandomString(20))
        .chargePointAmount(String.valueOf(random.nextInt(1000)))
        .errorCode(generateRandomString(5))
        .receiverIdentifierValue(generateRandomPhoneNumber())
        .orderState(generateRandomOrderState())
        .initiatingDeviceValue(generateRandomString(10))
        .txnTypeName(generateRandomString(15))
        .exchangeRate(String.valueOf(random.nextDouble() * 100))
        .initiatorIdentifierType(generateRandomString(8))
        .exeMode(generateRandomString(5))
        .transactionRecordVersion("1.0")
        .requesterIdentifierValue(generateRandomPhoneNumber())
        .transEndTime(getCurrentDateTime())
        .businessScope(generateRandomString(10))
        .creditPartyId(generateRandomString(10))
        .initiatorId(generateRandomString(10))
        .tax(String.valueOf(random.nextInt(100)))
        .procDefId(generateRandomString(10))
        .expireTime(getCurrentDateTime())
        .accessPointIP(generateRandomIpAddress())
        .traceInfo(generateRandomString(20))
        .redeemedPointType(generateRandomString(10))
        .initiatorIdentifierValue(generateRandomPhoneNumber())
        .initiatorType(generateRandomString(8))
        .isCleanFailed(random.nextBoolean() ? "Y" : "N")
        .debitAccountType(generateRandomString(8))
        .receiverTillId(generateRandomString(8))
        .conversationID(UUID.randomUUID().toString().substring(0, 10).replace("-", ""))
        .needClean(random.nextBoolean() ? "Y" : "N")
        .thirdPartyIP(generateRandomIpAddress())
        .thirdPartyId(generateRandomString(10))
        .parentOrderId(UUID.randomUUID().toString().substring(0, 10).replace("-", ""))
        .receiverOrgShortCode(generateRandomString(6))
        .debitPartyType(generateRandomString(8))
        .debitPartyId(generateRandomString(10))
        .reserve9(generateRandomString(10))
        .reserve8(generateRandomString(10))
        .creditPartyIdentifier(generateRandomPhoneNumber())
        .txnApproverOwnedIdentityId(generateRandomString(10))
        .requesterType(generateRandomString(8))
        .isPartialReversed(random.nextBoolean() ? "Y" : "N")
        .primaryPartyIdentifierValue(generateRandomPhoneNumber())
        .linkedOrderId(UUID.randomUUID().toString().substring(0, 10).replace("-", ""))
        .suspendTime(getCurrentDateTime())
        .initiatingTillNO(generateRandomString(8))
        .procInstId(generateRandomString(10))
        .debitPartyAccount(generateRandomAccountNumber())
        .serviceName(generateRandomString(15))
        .expiredTime(getCurrentDateTime())
        .orgAmount(String.valueOf(random.nextInt(100000)))
        .reasonTypeId(reasonTypeId)
        .linkedType(generateRandomString(8))
        .businessType(generateRandomString(8))
        .build();
  }

  private String generateRandomString(int length) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < length; i++) {
      sb.append((char) (random.nextInt(26) + 'A'));
    }
    return sb.toString();
  }

  private String generateRandomShortCode() {
    StringBuilder shortCode = new StringBuilder();
    for (int i = 0; i < 6; i++) {
      shortCode.append((random.nextInt(10)));
    }
    return shortCode.toString();
  }

  private String generateRandomPhoneNumber() throws IOException {
    List<String> phoneNumbers = jsonReaderService.readPhoneNumbers();
    if (phoneNumbers.isEmpty()) {
      throw new IllegalStateException("No phone numbers found");
    }
    return phoneNumbers.get(random.nextInt(phoneNumbers.size()));
  }

  private String generateRandomAccountNumber() {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < 10; i++) {
      sb.append(random.nextInt(10));
    }
    return sb.toString();
  }

  private String generateRandomPhoneNumberOutOfTable() {
    Random randomPhoneNumber = new Random();
    int subscriberNumber = randomPhoneNumber.nextInt(10000000);
    return String.format("+2517%07d", subscriberNumber);
  }


  private String generateRandomChannel() {
    String[] channels = {"USSD", "APP", "WEB", "ATM", "AGENT"};
    return channels[random.nextInt(channels.length)];
  }

  private String generateRandomTransactionStatus() {
    String[] statuses = {"COMPLETED"};
    return statuses[random.nextInt(statuses.length)];
  }

  private String generateRandomLanguageCode() {
    String[] codes = {"en", "sw", "fr"};
    return codes[random.nextInt(codes.length)];
  }

  private String generateRandomDeviceType() {
    String[] types = {"MOBILE", "TABLET", "DESKTOP", "POS"};
    return types[random.nextInt(types.length)];
  }

  private String generateRandomCurrency() {
    String[] currencies = {"ETB", "KES", "USD", "EUR", "GBP"};
    return currencies[random.nextInt(currencies.length)];
  }

  private String generateRandomCommandId() {
    String[] commands = {"CustomerPayBillOnline", "TransactionStatusQuery", "AccountBalance", "BusinessPayment"};
    return commands[random.nextInt(commands.length)];
  }

  private String generateRandomOrderState() {
    String[] states = {"COMPLETED", "FAILED", "REVERSED", "PENDING"};
    return states[random.nextInt(states.length)];
  }

  private String generateRandomIpAddress() {
    return random.nextInt(256) + "." + random.nextInt(256) + "." + random.nextInt(256) + "." + random.nextInt(256);
  }

  private String getCurrentDateTime() {
    return LocalDateTime.now().format(formatter);
  }
}
