package cdc

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgproto3/v2"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nmdra/outbox-go/internal/database"
	"github.com/nmdra/outbox-go/internal/kafka"
)

const (
	outputPlugin    = "pgoutput"
	slotName        = "outbox_slot"
	publicationName = "outbox_pub"
)

// StartListener connects to Postgres WAL and streams CDC events to Kafka.
// Fix 8: return error so callers can react to setup failures.
func StartListener(ctx context.Context, dbURL string, producer *kafka.Producer) error {
	slog.Info("starting wal listener",
		"slot", slotName,
		"publication", publicationName,
	)

	// Fix 3: establish a replication-mode connection.
	replCfg, err := pgconn.ParseConfig(dbURL)
	if err != nil {
		return fmt.Errorf("failed to parse postgres connection config: %w", err)
	}
	replCfg.RuntimeParams["replication"] = "database"

	conn, err := pgconn.ConnectConfig(ctx, replCfg)
	if err != nil {
		return fmt.Errorf("failed to connect to postgres: %w", err)
	}
	defer conn.Close(ctx)

	// Identify the server and get the current WAL LSN.
	sysident, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		return fmt.Errorf("IdentifySystem failed: %w", err)
	}

	// Create the replication slot if it doesn't exist yet.
	_, err = pglogrepl.CreateReplicationSlot(ctx, conn, slotName, outputPlugin,
		pglogrepl.CreateReplicationSlotOptions{Temporary: false})
	if err != nil {
		// "already exists" is fine — any other error is fatal.
		pgErr, ok := err.(*pgconn.PgError)
		if !ok || pgErr.Code != "42710" {
			return fmt.Errorf("CreateReplicationSlot failed: %w", err)
		}
	}

	// Start streaming from the last confirmed LSN.
	clientXLogPos := sysident.XLogPos
	err = pglogrepl.StartReplication(ctx, conn, slotName, clientXLogPos,
		pglogrepl.StartReplicationOptions{
			PluginArgs: []string{
				"proto_version '1'",
				fmt.Sprintf("publication_names '%s'", publicationName),
			},
		})
	if err != nil {
		return fmt.Errorf("StartReplication failed: %w", err)
	}

	// Fix 5: track LSN so we can acknowledge progress.
	standbyDeadline := time.Now().Add(10 * time.Second)

	relations := map[uint32]*pglogrepl.RelationMessage{}

	for {
		// Periodically send a standby status update even with no new messages.
		if time.Now().After(standbyDeadline) {
			err = pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
				WALWritePosition: clientXLogPos,
			})
			if err != nil {
				return fmt.Errorf("SendStandbyStatusUpdate failed: %w", err)
			}
			standbyDeadline = time.Now().Add(10 * time.Second)
		}

		// Use a short receive timeout so we can send keepalives on schedule.
		receiveCtx, cancel := context.WithDeadline(ctx, standbyDeadline)
		msg, err := conn.ReceiveMessage(receiveCtx)
		cancel()

		if err != nil {
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("fatal error receiving WAL message: %w", err)
		}

		// Fix 1: pgproto3 is now the standalone package — type assertion updated.
		pgMsg, ok := msg.(*pgproto3.CopyData)
		if !ok {
			continue
		}

		switch pgMsg.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			// Fix 7: handle parse error.
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(pgMsg.Data[1:])
			if err != nil {
				slog.Error("failed to parse primary keepalive message", "error", err)
				continue
			}
			if pkm.ReplyRequested {
				slog.Debug("primary keepalive requested reply",
					"server_wal_end", pkm.ServerWALEnd,
					"client_wal_position", clientXLogPos,
					"server_time", pkm.ServerTime,
				)
				err = pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
					WALWritePosition: clientXLogPos, // Fix 4: use tracked LSN
				})
				if err != nil {
					return fmt.Errorf("SendStandbyStatusUpdate failed: %w", err)
				}
				standbyDeadline = time.Now().Add(10 * time.Second)
			}

		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(pgMsg.Data[1:])
			if err != nil {
				slog.Error("failed to parse xlog data", "error", err)
				continue
			}

			// Fix 5: advance the LSN as we consume messages.
			if xld.WALStart > clientXLogPos {
				clientXLogPos = xld.WALStart
			}

			// Fix 2: decode the pgoutput logical replication message properly.
			event, err := parseWALData(xld.WALData, relations)
			if err != nil {
				slog.Error("failed to parse wal data", "error", err)
				continue
			}
			if event == nil {
				// Not an insert into the outbox table — skip.
				continue
			}

			key := event.AggregateID[:]
			value := event.Payload
			if err = producer.Publish(ctx, event.Topic, key, value); err != nil {
				slog.Error("failed to publish outbox event to kafka",
					"event_id", event.ID.String(),
					"topic", event.Topic,
					"error", err,
				)
				continue
			}
			slog.Info("processed wal outbox event",
				"event_id", event.ID.String(),
				"aggregate_type", event.AggregateType,
				"aggregate_id", event.AggregateID.String(),
				"topic", event.Topic,
			)
		}
	}
}

// parseWALData decodes a raw pgoutput WAL message.
// Fix 2: replaces the broken json.Unmarshal approach with proper pglogrepl decoding.
// It caches RelationMessages so column names are available when an InsertMessage arrives.
func parseWALData(walData []byte, relations map[uint32]*pglogrepl.RelationMessage) (*database.OutboxEvent, error) {
	logicalMsg, err := pglogrepl.Parse(walData)
	if err != nil {
		return nil, fmt.Errorf("Parse logical replication message: %w", err)
	}

	switch msg := logicalMsg.(type) {
	case *pglogrepl.RelationMessage:
		relations[msg.RelationID] = msg
		return nil, nil
	case *pglogrepl.InsertMessage:
		rel, ok := relations[msg.RelationID]
		if !ok {
			return nil, fmt.Errorf("unknown relation ID %d — relation message not yet received", msg.RelationID)
		}
		return buildOutboxEvent(rel, msg.Tuple)
	default:
		// UPDATE, DELETE, BEGIN, COMMIT, etc. — not relevant for the outbox.
		return nil, nil
	}
}

// buildOutboxEvent maps a decoded tuple row to an OutboxEvent using column metadata.
func buildOutboxEvent(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (*database.OutboxEvent, error) {
	// Build a column-name → raw-text map first.
	row := make(map[string]string, len(rel.Columns))
	for i, col := range rel.Columns {
		if i >= len(tuple.Columns) {
			break
		}
		tc := tuple.Columns[i]
		if tc.DataType == 't' { // 't' = text format
			row[col.Name] = string(tc.Data)
		}
	}

	idRaw, ok := row["id"]
	if !ok || idRaw == "" {
		return nil, fmt.Errorf("missing required outbox column: id")
	}
	id, err := uuid.Parse(idRaw)
	if err != nil {
		return nil, fmt.Errorf("invalid outbox id: %w", err)
	}

	aggregateType, ok := row["aggregate_type"]
	if !ok || aggregateType == "" {
		return nil, fmt.Errorf("missing required outbox column: aggregate_type")
	}
	aggregateIDRaw, ok := row["aggregate_id"]
	if !ok || aggregateIDRaw == "" {
		return nil, fmt.Errorf("missing required outbox column: aggregate_id")
	}
	aggregateID, err := uuid.Parse(aggregateIDRaw)
	if err != nil {
		return nil, fmt.Errorf("invalid aggregate_id: %w", err)
	}
	topic, ok := row["topic"]
	if !ok || topic == "" {
		return nil, fmt.Errorf("missing required outbox column: topic")
	}
	payload, ok := row["payload"]
	if !ok {
		return nil, fmt.Errorf("missing required outbox column: payload")
	}

	event := &database.OutboxEvent{
		ID:            id,
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		Topic:         topic,
		Payload:       []byte(payload),
	}
	return event, nil
}
