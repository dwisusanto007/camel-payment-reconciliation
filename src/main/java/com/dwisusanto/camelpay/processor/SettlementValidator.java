package com.dwisusanto.camelpay.processor;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Set;

import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.springframework.stereotype.Component;

import com.dwisusanto.camelpay.model.SettlementRecord;

import lombok.extern.slf4j.Slf4j;

/**
 * Business validation for a single settlement line.
 *
 * <p>Kept as a plain {@link Processor} rather than inline route logic so it can be
 * unit tested without starting a CamelContext, and so the rules live in one place
 * when compliance asks what gets rejected and why.
 *
 * <p>Sets two headers the router reads: {@code settlementValid} and, when invalid,
 * {@code rejectReason}.
 */
@Slf4j
@Component
public class SettlementValidator implements Processor {

    public static final String HEADER_VALID = "settlementValid";
    public static final String HEADER_REJECT_REASON = "rejectReason";

    /** Currencies this settlement stream is authorised to process. */
    private static final Set<String> SUPPORTED_CURRENCIES = Set.of("QAR", "SAR", "AED", "USD", "IDR");

    private static final Set<String> SUPPORTED_SCHEMES = Set.of("VISA", "MASTERCARD", "AMEX", "MADA");

    /** Amounts above this need manual approval under the four-eyes rule. */
    private static final BigDecimal MANUAL_REVIEW_THRESHOLD = new BigDecimal("50000.00");

    @Override
    public void process(Exchange exchange) {
        SettlementRecord record = exchange.getIn().getBody(SettlementRecord.class);

        String reason = validate(record);

        if (reason == null) {
            exchange.getIn().setHeader(HEADER_VALID, true);
            log.debug("Settlement {} passed validation", record.getTransactionId());
        } else {
            exchange.getIn().setHeader(HEADER_VALID, false);
            exchange.getIn().setHeader(HEADER_REJECT_REASON, reason);
            log.warn("Settlement {} rejected: {}",
                    record == null ? "<null>" : record.getTransactionId(), reason);
        }
    }

    /**
     * Runs every rule and returns the first failure, or null when the record is good.
     * Package private so the unit test can call it directly.
     */
    String validate(SettlementRecord record) {
        if (record == null) {
            return "EMPTY_RECORD";
        }
        if (isBlank(record.getTransactionId())) {
            return "MISSING_TRANSACTION_ID";
        }
        if (isBlank(record.getMerchantId())) {
            return "MISSING_MERCHANT_ID";
        }
        if (record.getAmount() == null) {
            return "MISSING_AMOUNT";
        }
        // A settlement file should never carry a zero or negative amount. If it does,
        // the upstream extract is broken and we want it quarantined, not booked.
        if (record.getAmount().signum() <= 0) {
            return "NON_POSITIVE_AMOUNT";
        }
        if (record.getAmount().compareTo(MANUAL_REVIEW_THRESHOLD) > 0) {
            return "EXCEEDS_MANUAL_REVIEW_THRESHOLD";
        }
        if (record.getCurrency() == null || !SUPPORTED_CURRENCIES.contains(record.getCurrency().toUpperCase())) {
            return "UNSUPPORTED_CURRENCY";
        }
        if (record.getCardScheme() == null || !SUPPORTED_SCHEMES.contains(record.getCardScheme().toUpperCase())) {
            return "UNSUPPORTED_SCHEME";
        }
        if (isBlank(record.getSettlementDate())) {
            return "MISSING_SETTLEMENT_DATE";
        }
        try {
            LocalDate.parse(record.getSettlementDate());
        } catch (DateTimeParseException ex) {
            return "MALFORMED_SETTLEMENT_DATE";
        }
        return null;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
