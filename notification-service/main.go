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

func sendToDLQ(ctx context.Context, reader *kafka.Reader, dlq *producer.DLQProducer, msg kafka.Message, reason string) {
	slog.Error("Sending message to DLQ", "reason", reason, "offset", msg.Offset)

	if err := dlq.PublishToDLQ(msg); err != nil {
		// DLQ itself failed - log and DON'T commit
		// Message will be redelivered and retried
		slog.Error("DLQ publish failed", "error", err)
		return
	}

	if err := reader.CommitMessages(ctx, msg); err != nil {
		slog.Error("Commit after DLQ failed", "error", err)
	}
}

func processWithRetry(task *TaskEvent, maxRetries int) error {
	for i := range maxRetries {
		err := sendNotification(task)
		if err == nil {
			return nil
		}

		slog.Warn(
			"Notification failed, retrying",
			"attempt", i+1,
			"task_id", task.ID,
			"error", err,
		)

		if i < maxRetries {
			time.Sleep(time.Duration(i+1) * time.Second)
		}
	}

	return fmt.Errorf("failed after %d retries", maxRetries)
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
			sendToDLQ(context.Background(), reader, dlqProducer, msg, "unmarshal failed")
			continue
		}

		if err := processWithRetry(task, 3); err != nil {
			log.Printf(
				"Notification failed after retries for task %d: %v",
				task.ID,
				err,
			)

			sendToDLQ(context.Background(), reader, dlqProducer, msg, "max retries exceeded")
			continue
		}

		if err := reader.CommitMessages(context.Background(), msg); err != nil {
			log.Printf("Failed to commit message: %v", err)
		}
	}
}
