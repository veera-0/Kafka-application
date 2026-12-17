# Kafka Application

A Spring Boot REST application that publishes plain-text messages to an Apache Kafka topic and consumes them with a standalone Kafka consumer.

## Features

- Exposes a REST endpoint for publishing messages
- Sends records to the `test-topic` Kafka topic
- Uses the `user-1` key for every published record
- Runs a background Kafka consumer that logs received records
- Includes Docker Compose configuration for a local KRaft-mode Kafka broker and Kafka UI

## Technology Stack

| Component | Technology |
|---|---|
| Language | Java 17 |
| Framework | Spring Boot 4.2.0 |
| Messaging | Apache Kafka / Spring Kafka |
| Build tool | Maven |
| Container platform | Docker Compose |
| Kafka broker | Apache Kafka 4.3.1 |
| Kafka UI | Kafbat UI |

## Architecture

```text
HTTP POST /send
      |
      v
KafkaController
      |
      v
KafkaProducerServiceImpl
      |
      +--> Spring KafkaTemplate
      |
      +--> Manual KafkaProducer
              |
              v
         test-topic
              |
              v
PlainMessageConsumer
  (plain-demo-group)
```

`POST /send` currently uses `KafkaProducerServiceImpl.sendProducerEventv2()`. That implementation creates a `ProducerRecord` with:

- Topic: `test-topic`
- Key: `user-1`
- Value: the request body

The `PlainMessageConsumer` starts in a background thread when the Spring application is initialized. It subscribes to `test-topic`, polls for records, and writes their key, value, partition, and offset to the application log.

## Prerequisites

- Java 17 or newer
- Maven 3.9+ or the included Maven Wrapper
- Docker with Docker Compose

## Run Locally

### 1. Start Kafka and Kafka UI

From the repository root:

```powershell
docker compose up -d
```

Docker Compose starts:

| Service | Address |
|---|---|
| Kafka broker | `localhost:9092` |
| Kafka controller/listener | Internal Docker network |
| Kafka UI | `http://localhost:8080` |

To stop and remove the containers:

```powershell
docker compose down
```

### 2. Start the Spring Boot application

Windows:

```powershell
.\mvnw.cmd spring-boot:run
```

Linux/macOS:

```bash
./mvnw spring-boot:run
```

The application listens on `http://localhost:8087`.

### 3. Publish a message

PowerShell:

```powershell
Invoke-RestMethod `
  -Uri "http://localhost:8087/send" `
  -Method Post `
  -ContentType "text/plain" `
  -Body "Hello from Kafka"
```

`curl`:

```bash
curl -X POST http://localhost:8087/send \
  -H "Content-Type: text/plain" \
  --data "Hello from Kafka"
```

Example response:

```text
Submitted: Hello from Kafka
```

The application log should show both the producer result and the consumer receipt, for example:

```text
Sent to partition 0 at offset 0
Received key=user-1 value=Hello from Kafka partition=0 offset=0
```

## Configuration

The application settings are in [src/main/resources/application.properties](src/main/resources/application.properties):

| Property | Default | Purpose |
|---|---|---|
| `server.port` | `8087` | Spring Boot HTTP port |
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Kafka broker address |
| `spring.kafka.consumer.group-id` | `demo-group` | Spring Kafka consumer group |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` | Initial offset policy |

The manual producer and consumer also define their broker and group settings in Java:

- Producer: [src/main/java/com/kafka/kafka_application/config/ProducerConfig.java](src/main/java/com/kafka/kafka_application/config/ProducerConfig.java)
- Consumer: [src/main/java/com/kafka/kafka_application/service/PlainMessageConsumer.java](src/main/java/com/kafka/kafka_application/service/PlainMessageConsumer.java)
- Broker settings: [docker-compose.yml](docker-compose.yml)

The manual consumer uses the group ID `plain-demo-group` and starts reading from the earliest available offset.

## API

### Publish a message

```http
POST /send
Content-Type: text/plain

<message>
```

**Response**

- Status: `200 OK`
- Body: `Submitted: <message>`

The request body must be a plain text string.

## Project Structure

```text
src/
  main/
    java/com/kafka/kafka_application/
      KafkaApplication.java             Spring Boot entry point
      config/
        ProducerConfig.java             Manual Kafka producer bean
      controller/
        KafkaController.java            REST endpoint
      service/
        KafkaProducerService.java       Producer service contract
        KafkaProducerServiceImpl.java   KafkaTemplate and manual producer logic
        PlainMessageConsumer.java       Background Kafka consumer
    resources/
      application.properties            Application configuration
  test/
    java/com/kafka/kafka_application/
      KafkaApplicationTests.java        Spring context test
docker-compose.yml                      Local Kafka broker and Kafka UI
pom.xml                                 Maven dependencies and build configuration
```

## Build and Test

Run all tests:

```powershell
.\mvnw.cmd test
```

Build the application JAR:

```powershell
.\mvnw.cmd clean package
```

The packaged JAR is created under `target/`.

Run the packaged application:

```powershell
java -jar target/kafka-application-0.0.1-SNAPSHOT.jar
```

## Kafka UI

Open `http://localhost:8080` to inspect:

- Brokers
- Topics
- Consumer groups
- Messages produced to `test-topic`

## Troubleshooting

### Application cannot connect to Kafka

Confirm that the broker is running:

```powershell
docker compose ps
```

Check broker logs:

```powershell
docker compose logs broker
```

Ensure `spring.kafka.bootstrap-servers` and `localhost:9092` are reachable. Kafka must be listening on the host port before the application starts or receives messages.

### Port conflicts

- Spring application: `8087`
- Kafka UI: `8080`
- Kafka broker: `9092`

If a port is already in use, stop the conflicting process or update the port in `application.properties` or `docker-compose.yml`.

### Messages do not appear

- Confirm Docker Compose is running.
- Confirm the application log contains `Sent to partition ...`.
- Open Kafka UI and verify that `test-topic` exists.
- Use `Content-Type: text/plain` when calling `/send`.

### Consumer does not receive old messages

The consumer uses `plain-demo-group` and an `earliest` offset reset. Kafka will not necessarily replay old messages for an existing consumer group that has already committed offsets. Restarting with a new group ID or resetting the group offsets can be used to reprocess messages.
