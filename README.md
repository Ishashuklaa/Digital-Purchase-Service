# Digital Purchase Service

A Java 17 / Spring Boot e-commerce backend used as a learning and engineering-extension project, with a focus on **payment reliability and asynchronous event delivery**.

> **Project provenance:** This repository is an adaptation of [William-Nogueira/ecommerce-api-spring-kafka](https://github.com/William-Nogueira/ecommerce-api-spring-kafka). The upstream application, architecture, and inherited features are not claimed as original work. This repository retains the upstream MIT license and copyright notice. The engineering improvements listed below describe changes made in this repository; see the commit history for their implementation.

## Engineering improvements

### 1. Duplicate payment-request protection
- Added database-backed payment-attempt claims keyed by order ID.
- Uses an atomic PostgreSQL insert with a uniqueness constraint so repeated delivery does not start another payment attempt while a claim already exists.
- Tracks payment outcomes such as `PROCESSING`, `AUTHORIZED`, `DECLINED`, and `UNKNOWN`.

### 2. Atomic decline handling
- Added a transactional repository operation that marks a payment attempt as declined and moves a pending order to failed together.
- If the expected order-state transition cannot be made, the transaction fails rather than leaving the payment and order records inconsistent.

### 3. Transactional outbox and coordinated publishing
- Persists the payment-authorized state and its confirmation event in one database transaction.
- Added an outbox publisher that claims pending events using PostgreSQL row locking with `FOR UPDATE SKIP LOCKED`.
- Uses a lease/claim token so multiple publisher instances can coordinate ownership of pending events.
- Waits for Kafka send acknowledgement before marking an event as published.

### 4. Automated tests and CI
- Added unit tests for payment success, decline, duplicate processing, server errors, and transport failures.
- Added Testcontainers-based integration coverage for PostgreSQL payment/outbox behavior and Kafka publishing.
- Configured GitHub Actions to run the Maven test suite on Java 17.

## Technology

- Java 17, Spring Boot, Maven
- Spring Web, Spring Data JPA
- PostgreSQL, Flyway
- Apache Kafka / Spring Kafka
- JUnit, Mockito, Testcontainers
- GitHub Actions

## Architecture notes

The payment path uses a database record to claim an order before contacting the payment provider. Successful authorization and the corresponding outbox event are committed together. A background publisher sends the event to Kafka; the downstream order-state transition is designed to be conditional so duplicate confirmation events do not repeatedly apply the same transition.

## Important limitations

This is a demonstrative project, not a production payment platform.

- Database deduplication alone cannot guarantee that a real provider will not charge twice if the provider processes a request but the application loses the response. Provider-side idempotency keys and reconciliation are still needed.
- `UNKNOWN` and stale `PROCESSING` attempts need a provider-aware reconciliation/recovery workflow; they must not be blindly retried.
- Outbox delivery is **at least once**. A crash after Kafka acknowledges a message but before the database marks it published can cause a duplicate publish. Consumers must remain idempotent.
- Outbox leases have a finite duration; long-running sends and lease renewal/expiry behavior deserve further hardening.
- The configured payment endpoint is a mock/demo endpoint, not a real payment gateway.
- Integration tests cover database claiming and outbox-to-Kafka publishing; they do not constitute a complete end-to-end test of every consumer-to-database failure scenario.

## Run locally

The Maven application is in [`ecommerce-api-spring-kafka/`](ecommerce-api-spring-kafka/).

Requirements: Docker with the Compose plugin.

```bash
cd ecommerce-api-spring-kafka
docker compose up --build
```

The Compose configuration maps the application to http://localhost:8081. Swagger UI is configured at http://localhost:8081/swagger-ui/index.html.

Run tests from the application directory:

```bash
./mvnw test
```

On Windows:

```powershell
.\mvnw.cmd test
```

The repository's GitHub Actions Maven test workflow has passed on the current `portfolio-remediation` branch. No coverage percentage is claimed.

## Upstream and license

- Original project: [William-Nogueira/ecommerce-api-spring-kafka](https://github.com/William-Nogueira/ecommerce-api-spring-kafka)
- The upstream MIT license and copyright notice are retained in [`ecommerce-api-spring-kafka/LICENSE`](ecommerce-api-spring-kafka/LICENSE).

When presenting this project, describe it as an **extension of an existing open-source codebase** and distinguish inherited functionality from the payment-reliability work implemented here.
