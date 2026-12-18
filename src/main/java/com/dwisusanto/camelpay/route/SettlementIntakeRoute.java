package com.dwisusanto.camelpay.route;

import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.dataformat.bindy.csv.BindyCsvDataFormat;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import com.dwisusanto.camelpay.model.SettlementRecord;
import com.dwisusanto.camelpay.processor.SettlementValidator;

import lombok.RequiredArgsConstructor;

/**
 * Intake pipeline for acquirer settlement files.
 *
 * <p>Enterprise integration patterns used here, and why:
 * <ul>
 *   <li><b>Dead Letter Channel</b> so a single poisoned line cannot stall the file.</li>
 *   <li><b>Splitter</b> with streaming, because settlement files run to hundreds of
 *       thousands of lines and must not be held in memory whole.</li>
 *   <li><b>Idempotent Consumer</b> against the database, because schemes redeliver.</li>
 *   <li><b>Content Based Router</b> to separate bookable records from quarantine.</li>
 *   <li><b>Wire Tap</b> to write an audit trail without slowing the booking path.</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
public class SettlementIntakeRoute extends RouteBuilder {

    private final SettlementValidator settlementValidator;

    @Qualifier("settlementIdempotentRepository")
    private final IdempotentRepository settlementIdempotentRepository;

    @Override
    public void configure() {

        BindyCsvDataFormat settlementCsv = new BindyCsvDataFormat(SettlementRecord.class);

        // Anything that still fails after retries goes to the dead letter route rather
        // than killing the consumer. Operations reconcile that table by hand.
        errorHandler(deadLetterChannel("direct:settlement-dead-letter")
                .maximumRedeliveries(3)
                .redeliveryDelay(2000)
                .backOffMultiplier(2)
                .useExponentialBackOff()
                .retryAttemptedLogLevel(LoggingLevel.WARN)
                .logStackTrace(true));

        // ---------------------------------------------------------------- file intake
        from("file:{{app.settlement.inbox}}"
                + "?include=.*\\.csv"
                + "&move=.done/${date:now:yyyyMMdd}/${file:name}"
                + "&moveFailed=.error/${date:now:yyyyMMdd}/${file:name}"
                + "&readLock=changed"
                + "&readLockCheckInterval=1000"
                + "&delay={{app.settlement.poll-delay}}")
            .routeId("settlement-file-intake")
            .log(LoggingLevel.INFO, "Picked up settlement file ${header.CamelFileName}")
            .unmarshal(settlementCsv)
            // streaming keeps one record in memory at a time instead of the whole file
            .split(body()).streaming()
                .to("direct:settlement-record")
            .end()
            .log(LoggingLevel.INFO, "Finished settlement file ${header.CamelFileName}");

        // ------------------------------------------------------------ one record
        from("direct:settlement-record")
            .routeId("settlement-record-processor")
            // Duplicate transaction ids are dropped silently. This is the whole reason
            // the repository is JDBC backed rather than in memory.
            .idempotentConsumer(simple("${body.transactionId}"), settlementIdempotentRepository)
            .process(settlementValidator)
            .choice()
                .when(header(SettlementValidator.HEADER_VALID).isEqualTo(true))
                    .to("direct:settlement-persist")
                .otherwise()
                    .to("direct:settlement-quarantine")
            .end();

        // ------------------------------------------------------------ persist
        from("direct:settlement-persist")
            .routeId("settlement-persist")
            // Audit runs on its own thread so a slow audit write does not delay booking.
            .wireTap("direct:settlement-audit")
            .to("sql:INSERT INTO settlement_record "
                    + "(transaction_id, merchant_id, card_scheme, amount, currency, settlement_date, status) "
                    + "VALUES "
                    + "(:#${body.transactionId}, :#${body.merchantId}, :#${body.cardScheme}, "
                    + " :#${body.amount}, :#${body.currency}, :#${body.settlementDate}, 'PENDING')")
            .log(LoggingLevel.DEBUG, "Booked settlement ${body.transactionId}");

        // ------------------------------------------------------------ quarantine
        from("direct:settlement-quarantine")
            .routeId("settlement-quarantine")
            .log(LoggingLevel.WARN,
                    "Quarantining ${body.transactionId}: ${header." + SettlementValidator.HEADER_REJECT_REASON + "}")
            .to("sql:INSERT INTO settlement_quarantine "
                    + "(transaction_id, merchant_id, amount, currency, reject_reason) "
                    + "VALUES "
                    + "(:#${body.transactionId}, :#${body.merchantId}, :#${body.amount}, "
                    + " :#${body.currency}, :#${header." + SettlementValidator.HEADER_REJECT_REASON + "})");

        // ------------------------------------------------------------ audit
        from("direct:settlement-audit")
            .routeId("settlement-audit")
            .to("sql:INSERT INTO settlement_audit (transaction_id, event) "
                    + "VALUES (:#${body.transactionId}, 'RECEIVED')");

        // ------------------------------------------------------------ dead letter
        from("direct:settlement-dead-letter")
            .routeId("settlement-dead-letter")
            .log(LoggingLevel.ERROR,
                    "Settlement record failed after retries. Cause: ${exception.message}")
            .to("sql:INSERT INTO settlement_quarantine "
                    + "(transaction_id, merchant_id, amount, currency, reject_reason) "
                    + "VALUES "
                    + "(:#${body.transactionId}, :#${body.merchantId}, :#${body.amount}, "
                    + " :#${body.currency}, 'PROCESSING_FAILURE')");
    }
}
