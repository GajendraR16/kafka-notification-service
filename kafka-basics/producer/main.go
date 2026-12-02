package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type TaskEvent struct {
	ID          int    `json:"id"`
	Action      string `json:"action"`
	Description string `json:"description"`
	Timestamp   string `json:"timestamp"`
}

func main() {
	w := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    "task-events",
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	messages := make([]kafka.Message, 20)
	for i := range messages {
		task := &TaskEvent{ID: i, Action: "created", Description: fmt.Sprintf("Learn Kafka - %d", i), Timestamp: time.Now().Format(time.RFC3339)}
		Jsontask, err := json.Marshal(task)
		if err != nil {
			log.Fatal(err)
			return
		}
		messages[i] = kafka.Message{
			Key:   fmt.Appendf(nil, "task-%d", i),
			Value: Jsontask,
		}
	}
	err := w.WriteMessages(context.Background(), messages...)
	if err != nil {
		log.Fatalf("Write Failed err = %s", err)
	}
}
