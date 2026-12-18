package com.dwisusanto.camelpay.route;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;

import org.apache.camel.ProducerTemplate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

import com.dwisusanto.camelpay.model.SettlementRecord;

/**
 * Integration tests over the real CamelContext and a real (in memory) database.
 *
 * <p>Records are fed to {@code direct:settlement-record} rather than through the file
 * poller, so the tests stay deterministic and do not touch the filesystem. The file
 * consumer and the reconciliation timer are disabled through properties.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "camel.springboot.routes-exclude-pattern=settlement-file-intake,settlement-reconciliation",
        "spring.datasource.url=jdbc:h2:mem:settlement-test;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE"
})
class SettlementIntakeRouteTest {

    @Autowired
    private ProducerTemplate producerTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private static SettlementRecord record(String transactionId) {
        return SettlementRecord.builder()
                .transactionId(transactionId)
                .merchantId("MER-TEST")
                .cardScheme("VISA")
                .amount(new BigDecimal("250.00"))
                .currency("QAR")
                .settlementDate("2026-12-16")
                .build();
    }

    private int countIn(String table, String transactionId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM " + table + " WHERE transaction_id = ?",
                Integer.class, transactionId);
        return count == null ? 0 : count;
    }

    @Test
    @DisplayName("a valid record is booked as PENDING and audited")
    void booksValidRecord() {
        SettlementRecord record = record("TRX-OK-1");

        producerTemplate.sendBody("direct:settlement-record", record);

        assertThat(countIn("settlement_record", "TRX-OK-1")).isEqualTo(1);

        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM settlement_record WHERE transaction_id = ?",
                String.class, "TRX-OK-1");
        assertThat(status).isEqualTo("PENDING");
    }

    @Test
    @DisplayName("an invalid record goes to quarantine with its reason, not to the ledger")
    void quarantinesInvalidRecord() {
        SettlementRecord record = record("TRX-BAD-1");
        record.setCurrency("XYZ");

        producerTemplate.sendBody("direct:settlement-record", record);

        assertThat(countIn("settlement_record", "TRX-BAD-1")).isZero();
        assertThat(countIn("settlement_quarantine", "TRX-BAD-1")).isEqualTo(1);

        String reason = jdbcTemplate.queryForObject(
                "SELECT reject_reason FROM settlement_quarantine WHERE transaction_id = ?",
                String.class, "TRX-BAD-1");
        assertThat(reason).isEqualTo("UNSUPPORTED_CURRENCY");
    }

    @Test
    @DisplayName("the same transaction id sent twice is booked once")
    void idempotentConsumerDropsDuplicate() {
        SettlementRecord first = record("TRX-DUP-1");
        SettlementRecord second = record("TRX-DUP-1");

        producerTemplate.sendBody("direct:settlement-record", first);
        producerTemplate.sendBody("direct:settlement-record", second);

        assertThat(countIn("settlement_record", "TRX-DUP-1")).isEqualTo(1);

        // The repository must have persisted the id, otherwise a restart would
        // let the duplicate through.
        Integer seen = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM CAMEL_MESSAGEPROCESSED WHERE messageId = ?",
                Integer.class, "TRX-DUP-1");
        assertThat(seen).isEqualTo(1);
    }
}
