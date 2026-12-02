package producer

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type DLQProducer struct {
	prod *kafka.Writer
}

func NewDLQProducer() *DLQProducer {
	return &DLQProducer{
		prod: &kafka.Writer{
			Addr:     kafka.TCP("localhost:9092"),
			Topic:    "task-events-dlq",
			Balancer: &kafka.LeastBytes{},
		},
	}
}

func (p *DLQProducer) PublishToDLQ(msg kafka.Message) error {
	return p.prod.WriteMessages(
		context.Background(),
		kafka.Message{
			Key:   msg.Key,
			Value: msg.Value,
		},
	)
}

func (p *DLQProducer) Close() error {
	return p.prod.Close()
}
