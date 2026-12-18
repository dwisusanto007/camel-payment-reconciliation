package com.dwisusanto.camelpay.route;

import java.util.Map;

import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * Scheduled reconciliation sweep.
 *
 * <p>Booked settlements land as PENDING. This route picks them up on a timer,
 * matches each one against the ledger, and moves it to RECONCILED or EXCEPTION.
 * It is the pattern behind every end-of-day reconciliation job in a payments
 * estate: poll, match, mark, report.
 *
 * <p>The SQL consumer uses {@code outputType=SelectList} and a batch limit so a
 * backlog cannot pull the whole table into memory in one sweep.
 */
@Slf4j
@Component
public class ReconciliationRoute extends RouteBuilder {

    @Override
    public void configure() {

        from("timer:reconciliation"
                + "?period={{app.reconciliation.period}}"
                + "&delay={{app.reconciliation.initial-delay}}")
            .routeId("settlement-reconciliation")
            .to("sql:SELECT transaction_id, merchant_id, amount, currency FROM settlement_record "
                    + "WHERE status = 'PENDING' "
                    + "ORDER BY id "
                    + "LIMIT {{app.reconciliation.batch-size}}"
                    + "?outputType=SelectList")
            .choice()
                .when(simple("${body.size()} == 0"))
                    .log(LoggingLevel.DEBUG, "Nothing pending to reconcile")
                .otherwise()
                    .log(LoggingLevel.INFO, "Reconciling ${body.size()} pending settlements")
                    .split(body()).streaming()
                        .to("direct:reconcile-one")
                    .end()
            .end();

        from("direct:reconcile-one")
            .routeId("settlement-reconcile-one")
            .process(exchange -> {
                @SuppressWarnings("unchecked")
                Map<String, Object> row = exchange.getIn().getBody(Map.class);

                // Column names come back upper case from H2 and most Oracle setups,
                // lower case from PostgreSQL, so read defensively.
                String transactionId = stringValue(row, "TRANSACTION_ID", "transaction_id");

                // Stand-in for the real ledger lookup. In production this is a call to
                // the core banking ledger or the scheme's clearing file.
                boolean matched = transactionId != null && !transactionId.endsWith("X");

                exchange.getIn().setHeader("reconTransactionId", transactionId);
                exchange.getIn().setHeader("reconStatus", matched ? "RECONCILED" : "EXCEPTION");
            })
            .to("sql:UPDATE settlement_record SET status = :#${header.reconStatus}, "
                    + "reconciled_at = CURRENT_TIMESTAMP "
                    + "WHERE transaction_id = :#${header.reconTransactionId}")
            .log(LoggingLevel.DEBUG, "Settlement ${header.reconTransactionId} -> ${header.reconStatus}");
    }

    private static String stringValue(Map<String, Object> row, String... keys) {
        if (row == null) {
            return null;
        }
        for (String key : keys) {
            Object value = row.get(key);
            if (value != null) {
                return value.toString();
            }
        }
        return null;
    }
}
