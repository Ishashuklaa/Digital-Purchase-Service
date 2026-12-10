# E-commerce API — learning and extension project

A Java 17 / Spring Boot backend for an e-commerce domain. The codebase includes REST controllers for customers, products, shopping carts, orders, addresses and payments, with PostgreSQL persistence and integrations/configuration for Kafka and Redis.

> **Source attribution:** This repository is derived from the open-source project [William-Nogueira/ecommerce-api-spring-kafka](https://github.com/William-Nogueira/ecommerce-api-spring-kafka). The original implementation and its architecture are not represented here as independently authored work. The upstream MIT license and copyright notice are retained in [LICENSE](LICENSE). Any changes made in this repository should be evaluated from the commit history and described specifically; do not assume every feature listed below was independently implemented by this repository's owner.

## Technology

- Java 17
- Spring Boot 3.5.3 (Maven parent in `pom.xml`)
- Spring Web, Spring Data JPA, Bean Validation and Actuator
- PostgreSQL and Flyway
- Apache Kafka / Spring Kafka
- Redis / Spring Cache
- MapStruct, Lombok and SpringDoc OpenAPI
- JUnit / Spring Boot Test dependencies

## Repository layout

The Maven application is in `ecommerce-api-spring-kafka/`.

- `src/main/java` — application code
- `src/main/resources` — application configuration and database resources
- `src/test/java` — test source tree
- `docker-compose.yml` — local application, PostgreSQL, Kafka, Zookeeper and Redis services
- `Dockerfile` — application container build

## Run locally

Requirements: Docker with the Compose plugin.

```bash
cd ecommerce-api-spring-kafka
docker compose up --build
```

The Compose configuration maps the application to http://localhost:8081. Swagger UI is configured at http://localhost:8081/swagger-ui/index.html.

To run the Maven test suite from the application directory:

```bash
./mvnw test
```

On Windows:

```powershell
.\mvnw.cmd test
```

**Testing note:** Test dependencies and a test source tree are present. A passing test run and measured coverage have not been independently verified as part of this documentation update. Do not quote a coverage percentage until it has been generated from a local test run.

## Before describing this project on a résumé

This is an adapted codebase. Describe it as an adaptation/extension unless you have independently implemented and can demonstrate specific changes. For every original contribution, document:

1. The problem you chose to solve.
2. The design and implementation you wrote.
3. Tests that exercise the new behavior.
4. Evidence in the commit history and a clear explanation of trade-offs.

Do not claim inherited upstream functionality as your individual contribution.

## License and upstream

The project retains the upstream MIT license and copyright notice. See [LICENSE](LICENSE) and the [upstream repository](https://github.com/William-Nogueira/ecommerce-api-spring-kafka).
