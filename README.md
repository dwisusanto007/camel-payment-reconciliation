# Settlement intake and reconciliation with Apache Camel

A small Spring Boot service that takes acquirer settlement files, validates each
line, books it through JDBC, and reconciles it on a schedule.

I built this to work through Apache Camel properly rather than read about it. The
problem it solves is one I have worked on directly: payment files arrive, some
lines are bad, some arrive twice, and nothing may be booked twice or silently
dropped.

## What it does

```
settlement file (CSV)
        │
        ▼
  Splitter (streaming)
        │
        ▼
  Idempotent Consumer  ──── duplicate ──▶ dropped
   (JDBC backed)
        │
        ▼
  Validation
        │
   ┌────┴────┐
   ▼         ▼
 valid    invalid
   │         │
   │         ▼
   │   settlement_quarantine
   │
   ├──▶ Wire Tap ──▶ settlement_audit
   ▼
settlement_record (PENDING)
        │
        ▼
  timer sweep ──▶ RECONCILED / EXCEPTION
```

## Integration patterns used

| Pattern | Where | Why it is there |
| --- | --- | --- |
| Splitter (streaming) | `SettlementIntakeRoute` | Settlement files run to hundreds of thousands of lines, so the file is never held in memory whole |
| Idempotent Consumer | `SettlementIntakeRoute` | Schemes redeliver files and operations re-drop them. Backed by JDBC so a restart does not reopen the window, and so several instances share one view |
| Content Based Router | `SettlementIntakeRoute` | Splits bookable records from quarantine |
| Wire Tap | `SettlementIntakeRoute` | Audit trail written off the hot path |
| Dead Letter Channel | `SettlementIntakeRoute` | One poisoned line must not stall the file. Three retries with exponential backoff, then quarantine |
| Polling Consumer | `ReconciliationRoute` | Scheduled sweep with a batch limit so a backlog cannot pull the whole table at once |

## Camel with JDBC

The SQL component does all database work, with named parameters bound from the
message:

```java
.to("sql:INSERT INTO settlement_record "
        + "(transaction_id, merchant_id, card_scheme, amount, currency, settlement_date, status) "
        + "VALUES "
        + "(:#${body.transactionId}, :#${body.merchantId}, :#${body.cardScheme}, "
        + " :#${body.amount}, :#${body.currency}, :#${body.settlementDate}, 'PENDING')")
```

Reads use `outputType=SelectList` with a batch limit. The idempotent repository is
`JdbcMessageIdRepository` on the same `DataSource`, so deduplication and booking
share one database rather than drifting apart.

## Running it

```bash
mvn test          # unit tests and route integration tests
mvn spring-boot:run
```

Then drop a file in the inbox:

```bash
mkdir -p data/inbox
cp src/main/resources/sample/settlements-sample.csv data/inbox/
```

The sample file is deliberately dirty. It contains a negative amount, an amount
over the manual review threshold, an unsupported currency, an unsupported scheme,
a malformed date, a record that fails reconciliation, and one exact duplicate of
the first line. Six of the ten lines should end up somewhere other than the happy
path.

## Stack

Java 17, Spring Boot 3.3, Apache Camel 4.8, Flyway, H2, JUnit 5, Mockito, AssertJ.

H2 keeps the project runnable with no setup. Nothing in the routes is H2 specific;
pointing `spring.datasource.url` at PostgreSQL or Oracle and adding the driver is
the only change needed.

## Tests

- `SettlementValidatorTest` — every business rule on its own, no CamelContext, so
  the loop stays fast. Includes the boundary case where an amount sits exactly on
  the manual review threshold.
- `SettlementIntakeRouteTest` — real CamelContext and real database. Checks that a
  valid record is booked as PENDING, that an invalid one lands in quarantine with
  its reason and never reaches the ledger, and that a duplicate transaction id is
  booked once and recorded in the idempotent repository.

## Notes and trade-offs

- The ledger match in `ReconciliationRoute` is a stand-in. In production that is a
  call to core banking or the scheme clearing file. Everything around it, the
  batching, the status transitions, and the update, is real.
- Column names are read defensively in the reconciliation processor because H2 and
  Oracle return them upper case while PostgreSQL returns them lower case.
- The quarantine table is deliberately not a dead letter queue. Operations works it
  by hand, which is what reconciliation teams actually do with rejected settlement
  lines.
- `settlement_record.transaction_id` carries a unique constraint as a second line of
  defence. The idempotent consumer should catch duplicates first, but the database
  is the thing that cannot be bypassed.
