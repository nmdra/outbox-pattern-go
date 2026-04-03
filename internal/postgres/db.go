package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/nmdra/outbox-go/internal/models"

	"github.com/nmdra/outbox-go/internal/database" // This is your sqlc auto-generated package!

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// InitDB only establishes the connection pool. Migrations handle the tables.
func InitDB(ctx context.Context, dbURL string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return nil, fmt.Errorf("unable to connect to database: %v", err)
	}
	return pool, nil
}

// CreateOrderTx inserts the order and the outbox event in a single atomic transaction.
func CreateOrderTx(ctx context.Context, pool *pgxpool.Pool, order models.Order) error {
	// Begin the pgx transaction
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	// Safe to call, does nothing if transaction is already committed
	defer tx.Rollback(ctx)

	// Bind the sqlc queries to THIS specific transaction
	q := database.New(pool).WithTx(tx)

	// Insert the Order
	err = q.CreateOrder(ctx, database.CreateOrderParams{
		ID:          order.ID,
		ProductName: order.ProductName,
		Quantity:    int32(order.Quantity),
	})
	if err != nil {
		return err
	}

	// Insert the Outbox Event
	payload, _ := json.Marshal(order)
	err = q.CreateOutboxEvent(ctx, database.CreateOutboxEventParams{
		ID:            uuid.New(),
		AggregateType: "Order",
		AggregateID:   order.ID,
		Topic:         "orders.events",
		Payload:       payload,
	})
	if err != nil {
		return err
	}

	// Commit both to the database
	return tx.Commit(ctx)
}
