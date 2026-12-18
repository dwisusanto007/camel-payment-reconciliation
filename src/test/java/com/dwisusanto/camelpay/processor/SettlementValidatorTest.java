package com.dwisusanto.camelpay.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;

import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.dwisusanto.camelpay.model.SettlementRecord;

/**
 * Pure unit tests. No CamelContext is started, which keeps the feedback loop fast
 * and makes each business rule assertable on its own.
 */
class SettlementValidatorTest {

    private final SettlementValidator validator = new SettlementValidator();

    private static SettlementRecord.SettlementRecordBuilder valid() {
        return SettlementRecord.builder()
                .transactionId("TRX-1")
                .merchantId("MER-1")
                .cardScheme("VISA")
                .amount(new BigDecimal("100.00"))
                .currency("QAR")
                .settlementDate("2026-12-16");
    }

    @Test
    @DisplayName("a well formed record passes")
    void acceptsValidRecord() {
        assertThat(validator.validate(valid().build())).isNull();
    }

    @Test
    @DisplayName("a null record is rejected rather than throwing")
    void rejectsNullRecord() {
        assertThat(validator.validate(null)).isEqualTo("EMPTY_RECORD");
    }

    @ParameterizedTest(name = "{0} is rejected as {1}")
    @CsvSource({
            "'',MISSING_TRANSACTION_ID"
    })
    @DisplayName("a blank transaction id is rejected")
    void rejectsBlankTransactionId(String transactionId, String expected) {
        SettlementRecord record = valid().transactionId(transactionId).build();
        assertThat(validator.validate(record)).isEqualTo(expected);
    }

    @Test
    void rejectsMissingMerchantId() {
        assertThat(validator.validate(valid().merchantId(null).build()))
                .isEqualTo("MISSING_MERCHANT_ID");
    }

    @Test
    void rejectsMissingAmount() {
        assertThat(validator.validate(valid().amount(null).build()))
                .isEqualTo("MISSING_AMOUNT");
    }

    @ParameterizedTest
    @CsvSource({"0.00", "-0.01", "-999.99"})
    @DisplayName("zero and negative amounts never get booked")
    void rejectsNonPositiveAmount(String amount) {
        SettlementRecord record = valid().amount(new BigDecimal(amount)).build();
        assertThat(validator.validate(record)).isEqualTo("NON_POSITIVE_AMOUNT");
    }

    @Test
    @DisplayName("amounts over the four-eyes threshold go to manual review")
    void rejectsAmountOverThreshold() {
        SettlementRecord record = valid().amount(new BigDecimal("50000.01")).build();
        assertThat(validator.validate(record)).isEqualTo("EXCEEDS_MANUAL_REVIEW_THRESHOLD");
    }

    @Test
    @DisplayName("the threshold itself is still accepted")
    void acceptsAmountExactlyAtThreshold() {
        SettlementRecord record = valid().amount(new BigDecimal("50000.00")).build();
        assertThat(validator.validate(record)).isNull();
    }

    @Test
    void rejectsUnsupportedCurrency() {
        assertThat(validator.validate(valid().currency("XYZ").build()))
                .isEqualTo("UNSUPPORTED_CURRENCY");
    }

    @Test
    @DisplayName("currency matching is case insensitive")
    void acceptsLowerCaseCurrency() {
        assertThat(validator.validate(valid().currency("qar").build())).isNull();
    }

    @Test
    void rejectsUnsupportedScheme() {
        assertThat(validator.validate(valid().cardScheme("DISCOVER").build()))
                .isEqualTo("UNSUPPORTED_SCHEME");
    }

    @Test
    void rejectsMalformedSettlementDate() {
        assertThat(validator.validate(valid().settlementDate("2026-13-99").build()))
                .isEqualTo("MALFORMED_SETTLEMENT_DATE");
    }

    @Test
    @DisplayName("process() sets the valid header the router reads")
    void setsValidHeaderOnSuccess() {
        Exchange exchange = mock(Exchange.class);
        Message message = mock(Message.class);
        when(exchange.getIn()).thenReturn(message);
        when(message.getBody(SettlementRecord.class)).thenReturn(valid().build());

        validator.process(exchange);

        verify(message).setHeader(SettlementValidator.HEADER_VALID, true);
        verify(message, times(0)).setHeader(SettlementValidator.HEADER_REJECT_REASON, anyString());
    }

    @Test
    @DisplayName("process() sets the reject reason so quarantine can record it")
    void setsRejectReasonOnFailure() {
        Exchange exchange = mock(Exchange.class);
        Message message = mock(Message.class);
        when(exchange.getIn()).thenReturn(message);
        when(message.getBody(SettlementRecord.class))
                .thenReturn(valid().currency("XYZ").build());

        validator.process(exchange);

        verify(message).setHeader(SettlementValidator.HEADER_VALID, false);
        verify(message).setHeader(SettlementValidator.HEADER_REJECT_REASON, "UNSUPPORTED_CURRENCY");
    }
}
