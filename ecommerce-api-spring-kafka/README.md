# E-commerce API — engineering extension

This directory contains the Maven application for the Digital Purchase Service repository.

> **Source attribution:** This application is derived from [William-Nogueira/ecommerce-api-spring-kafka](https://github.com/William-Nogueira/ecommerce-api-spring-kafka). The upstream application and inherited architecture are not claimed as original work. The upstream MIT license and copyright notice are retained in [LICENSE](LICENSE). See the repository-root [README](../README.md) for the project overview, implemented extensions, tests, and known limitations.

## Application technology

- Java 17
- Spring Boot 3.5.3
- Spring Web, Spring Data JPA, Bean Validation and Actuator
- PostgreSQL and Flyway
- Apache Kafka / Spring Kafka
- Redis / Spring Cache
- MapStruct and Lombok
- JUnit, Mockito and Testcontainers

## Repository layout

- `src/main/java` — application code
- `src/main/resources` — application configuration and database migrations
- `src/test/java` — unit and integration tests
- `docker-compose.yml` — local application and supporting services
- `Dockerfile` — application container build

## Run locally

Requirements: Docker with the Compose plugin.

```bash
docker compose up --build
```

The Compose configuration maps the application to http://localhost:8081. Swagger UI is configured at http://localhost:8081/swagger-ui/index.html.

## Run tests

```bash
./mvnw test
```

On Windows:

```powershell
.\mvnw.cmd test
```

The current repository workflow runs the Maven test suite on Java 17. See the root README for the verified CI status and the scope/limitations of the tests.

## License

The upstream MIT license and copyright notice are retained in [LICENSE](LICENSE).
