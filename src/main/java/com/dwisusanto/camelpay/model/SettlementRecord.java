package com.dwisusanto.camelpay.model;

import java.math.BigDecimal;

import org.apache.camel.dataformat.bindy.annotation.CsvRecord;
import org.apache.camel.dataformat.bindy.annotation.DataField;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * One settlement line as it arrives from an acquirer or scheme file.
 *
 * <p>Bindy maps the CSV positionally, so {@code pos} must stay in step with the
 * column order in the incoming file. The header line is skipped.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@CsvRecord(separator = ",", skipFirstLine = true, crlf = "UNIX")
public class SettlementRecord {

    @DataField(pos = 1)
    private String transactionId;

    @DataField(pos = 2)
    private String merchantId;

    @DataField(pos = 3)
    private String cardScheme;

    /**
     * Settlement amount in major units. Bindy parses this with two decimal places,
     * which matches the file contract. Anything else fails fast at unmarshal time.
     */
    @DataField(pos = 4, precision = 2)
    private BigDecimal amount;

    @DataField(pos = 5)
    private String currency;

    /** ISO-8601 date, kept as text here and validated downstream. */
    @DataField(pos = 6)
    private String settlementDate;
}
