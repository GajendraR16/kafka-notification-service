# Task Notification Service (Kafka Consumer)

A Kafka consumer in Go that reads task events and sends notifications. It uses manual offset commits (at-least-once delivery), retries with backoff, and sends messages it cannot process to a dead-letter topic.

The events come from the Task API ([task-api repo link](https://github.com/GajendraR16/task-api-aws)), which publishes `created` and `completed` events to the `task-events` topic.

## How it works

```text
Task API → Kafka topic: task-events → notification-service (group: notification-service)
                                          ├─ success → commit offset
                                          ├─ invalid JSON → task-events-dlq → commit offset
                                          └─ fails after 3 retries → task-events-dlq → commit offset
```

## Run it

1. Start Kafka:
```bash
docker compose up -d
```
2. Create the topics (3 partitions lets you run up to 3 consumers in one group):
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic task-events --partitions 3
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic task-events-dlq
```
3. Start the consumer:
```bash
go run ./notification-service
```
4. Send an event by creating a task through the Task API running on your host, or publish a test message with the console producer.

## Try the failure path

Publish a message that is not valid JSON and watch it go to the dead-letter topic:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic task-events
> not json
```

## Design decisions

- Offsets are committed after processing (`FetchMessage` then `CommitMessages`). A crash before the commit means the message is redelivered, so the service is at-least-once.
- A message that fails parsing or exhausts its retries goes to the dead-letter topic. The offset is committed only if the dead-letter publish succeeds. If it fails, the service stops without committing, so the message is redelivered on restart instead of being skipped by a later commit.
- Retry backoff grows by one second per attempt (1s, 2s, 3s).
- Consumer scaling is capped by partition count. One partition per active consumer in the group.

## Known limitations

- The "notification" is simulated: it logs a line and sends no real email.
- Processing is not idempotent. A redelivered message sends a duplicate notification.
- Because the simulated send never fails, the retry path only runs if you change that function. Only the invalid-JSON path reaches the DLQ today.
- A Kafka read error or a failed dead-letter publish stops the whole service.
- Kafka runs without a volume, so data is lost when the container is removed.
- The broker address is hard-coded to `localhost:9092`.