package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

type TaskEvent struct {
	ID          int    `json:"id"`
	Action      string `json:"action"`
	Description string `json:"description"`
	Timestamp   string `json:"timestamp"`
}

func main() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		GroupID: "audit-service",
		Topic:   "task-events",
	})
	defer r.Close()

	for {
		m, err := r.FetchMessage(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		task := &TaskEvent{}
		err = json.Unmarshal(m.Value, task)

		fmt.Printf("Received: key=%s| offset=%d|partition=%d \n",
			m.Key, m.Offset, m.Partition)
		fmt.Printf("Sending notification for task %d: action %s\n", task.ID, task.Action)

		if err := r.CommitMessages(context.Background(), m); err != nil {
			log.Printf("commit failed: %v", err)
		}
	}
}
