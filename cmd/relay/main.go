package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/google/uuid"
	"github.com/nmdra/outbox-go/internal/cdc"
	"github.com/nmdra/outbox-go/internal/kafka"
	"github.com/nmdra/outbox-go/internal/models"
	"github.com/nmdra/outbox-go/internal/postgres"
)

func main() {
	ctx := context.Background()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Load Config
	dbURL := os.Getenv("DB_URL")
	kafkaURL := os.Getenv("KAFKA_BROKER")

	// Init Database Connection
	dbPool, err := postgres.InitDB(ctx, dbURL)
	if err != nil {
		panic(fmt.Sprintf("Failed to initialize database: %v", err))
	}
	defer dbPool.Close()

	// Init Kafka Producer
	kafkaProducer := kafka.NewProducer(kafkaURL)
	defer kafkaProducer.Close()

	// Start the CDC Listener in a background Go routine
	go func() {
		if err := cdc.StartListener(ctx, dbURL, kafkaProducer); err != nil {
			slog.Error("wal listener stopped with error", "error", err)
		}
	}()

	// Setup HTTP Server to trigger an Order
	http.HandleFunc("/create-order", func(w http.ResponseWriter, r *http.Request) {
		order := models.Order{
			ID:          uuid.New(),
			ProductName: "Mechanical Keyboard",
			Quantity:    1,
		}

		err := postgres.CreateOrderTx(ctx, dbPool, order)
		if err != nil {
			slog.Error("failed to create order transaction", "order_id", order.ID.String(), "error", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		slog.Info("order created and outbox event staged", "order_id", order.ID.String())

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"status": "Order created & outbox event staged successfully",
		})
	})

	slog.Info("http server starting", "addr", ":8080")
	slog.Debug("try triggering an order", "command", "curl -X POST http://localhost:8080/create-order")

	err = http.ListenAndServe(":8080", nil)
	if err != nil {
		slog.Error("http server failed", "error", err)
		panic(fmt.Sprintf("http server failed: %v", err))
	}
}
