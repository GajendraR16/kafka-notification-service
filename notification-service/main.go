package main

import (
	"context"
	"encoding/json"
	"fmt"
	"kafka-basics/notification-service/producer"
	"log"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

type TaskEvent struct {
	ID          int    `json:"id"`
	Action      string `json:"action"`
	Description string `json:"description"`
	Timestamp   string `json:"timestamp"`
}

func sendNotification(task *TaskEvent) error {
	fmt.Printf(
		"📧 Email notification sent for task %d (action: %s)\n",
		task.ID,
		task.Action,
	)

	return nil
}

func sendToDLQ(ctx context.Context, reader *kafka.Reader, dlq *producer.DLQProducer, msg kafka.Message, reason string) error {
	slog.Error("Sending message to DLQ", "reason", reason, "offset", msg.Offset)

	if err := dlq.PublishToDLQ(msg); err != nil {
		// Do not commit and do not move on: a later commit on this partition
		// would skip this message. Stopping means it is redelivered on restart.
		return fmt.Errorf("DLQ publish failed for offset %d: %w", msg.Offset, err)
	}

	if err := reader.CommitMessages(ctx, msg); err != nil {
		slog.Error("Commit after DLQ failed", "error", err)
	}
	return nil
}

// processWithRetry makes one attempt plus up to maxRetries retries,
// waiting 1s, 2s, 3s... before each retry.
func processWithRetry(task *TaskEvent, maxRetries int) error {
	var err error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * time.Second)
		}

		if err = sendNotification(task); err == nil {
			return nil
		}

		slog.Warn(
			"Notification failed",
			"attempt", attempt+1,
			"task_id", task.ID,
			"error", err,
		)
	}

	return fmt.Errorf("failed after %d retries: %w", maxRetries, err)
}

func main() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		GroupID: "notification-service",
		Topic:   "task-events",
	})

	defer reader.Close()

	dlqProducer := producer.NewDLQProducer()
	defer dlqProducer.Close()

	for {
		msg, err := reader.FetchMessage(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		task := &TaskEvent{}

		if err := json.Unmarshal(msg.Value, task); err != nil {
			if err := sendToDLQ(context.Background(), reader, dlqProducer, msg, "unmarshal failed"); err != nil {
				log.Fatal(err)
			}
			continue
		}

		if err := processWithRetry(task, 3); err != nil {
			log.Printf(
				"Notification failed after retries for task %d: %v",
				task.ID,
				err,
			)

			if err := sendToDLQ(context.Background(), reader, dlqProducer, msg, "max retries exceeded"); err != nil {
				log.Fatal(err)
			}
			continue
		}

		if err := reader.CommitMessages(context.Background(), msg); err != nil {
			log.Printf("Failed to commit message: %v", err)
		}
	}
}
