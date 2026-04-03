package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(brokerURL string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokerURL),
			Balancer: &kafka.LeastBytes{},
		},
	}
}

func (p *Producer) Publish(ctx context.Context, topic string, key []byte, value []byte) error {
	err := p.writer.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   key,
		Value: value,
	})
	if err != nil {
		slog.Error("failed to publish kafka message",
			"topic", topic,
			"key_size", len(key),
			"value_size", len(value),
			"error", err,
		)
		return fmt.Errorf("failed to write message: %w", err)
	}
	slog.Info("published kafka message",
		"topic", topic,
		"key_size", len(key),
		"value_size", len(value),
	)
	return nil
}

func (p *Producer) Close() {
	if err := p.writer.Close(); err != nil {
		slog.Error("failed to close kafka writer", "error", err)
		return
	}
	slog.Info("closed kafka writer")
}
