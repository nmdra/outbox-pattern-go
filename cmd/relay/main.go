package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	go cdc.StartListener(ctx, dbURL, kafkaProducer)

	// Setup HTTP Server to trigger an Order
	http.HandleFunc("/create-order", func(w http.ResponseWriter, r *http.Request) {
		order := models.Order{
			ID:          uuid.New(),
			ProductName: "Mechanical Keyboard",
			Quantity:    1,
		}

		err := postgres.CreateOrderTx(ctx, dbPool, order)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"status": "Order created & outbox event staged successfully",
		})
	})

	fmt.Println("Server running on :8080.")
	fmt.Println("Try triggering an order -> curl -X POST http://localhost:8080/create-order")

	err = http.ListenAndServe(":8080", nil)
	if err != nil {
		panic(err)
	}
}
