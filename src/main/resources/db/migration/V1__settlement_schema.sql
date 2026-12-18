-- Settlement records booked from acquirer files.
CREATE TABLE settlement_record (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id  VARCHAR(64)  NOT NULL,
    merchant_id     VARCHAR(64)  NOT NULL,
    card_scheme     VARCHAR(32),
    amount          DECIMAL(18, 2) NOT NULL,
    currency        VARCHAR(3)   NOT NULL,
    settlement_date VARCHAR(10)  NOT NULL,
    status          VARCHAR(20)  NOT NULL,
    reconciled_at   TIMESTAMP,
    created_at      TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_settlement_transaction UNIQUE (transaction_id)
);

CREATE INDEX idx_settlement_status ON settlement_record (status);

-- Records that failed validation or processing. Operations works this table by hand.
CREATE TABLE settlement_quarantine (
    id             BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id VARCHAR(64),
    merchant_id    VARCHAR(64),
    amount         DECIMAL(18, 2),
    currency       VARCHAR(3),
    reject_reason  VARCHAR(64) NOT NULL,
    created_at     TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Append only audit trail, written by the wire tap.
CREATE TABLE settlement_audit (
    id             BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id VARCHAR(64),
    event          VARCHAR(32) NOT NULL,
    created_at     TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Table layout expected by Camel's JdbcMessageIdRepository. Column names and
-- types are fixed by the component, so do not rename them.
CREATE TABLE CAMEL_MESSAGEPROCESSED (
    processorName VARCHAR(255),
    messageId     VARCHAR(100),
    createdAt     TIMESTAMP,
    CONSTRAINT pk_camel_messageprocessed PRIMARY KEY (processorName, messageId)
);
