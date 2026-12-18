package com.dwisusanto.camelpay.config;

import javax.sql.DataSource;

import org.apache.camel.processor.idempotent.jdbc.JdbcMessageIdRepository;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Idempotent repository backed by the same DataSource the routes write through.
 *
 * <p>Settlement files get resent. A scheme will redeliver yesterday's file after a
 * network failure, and operations will sometimes drop the same file in the inbox
 * twice. Holding the processed transaction ids in the database rather than in
 * memory means a restart does not reopen that window, and it also means several
 * instances of this service share one view of what has already been booked.
 */
@Configuration
public class IdempotencyConfig {

    /** Matches the table created in V1__settlement_schema.sql. */
    public static final String PROCESSOR_NAME = "settlementIntake";

    @Bean
    public IdempotentRepository settlementIdempotentRepository(DataSource dataSource) {
        return new JdbcMessageIdRepository(dataSource, PROCESSOR_NAME);
    }
}
