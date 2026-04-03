# Outbox Pattern

## The Problem: Dual-Write Dilemma

In an event-driven e-commerce system, when a user places an order, two actions must occur:

1. Save the new order in the database
2. Send an **"OrderCreated"** event to a message broker (e.g., Kafka) so the Inventory Service can reserve items

However, this introduces hidden risks:
* **Database succeeds, message fails:**
  The order is saved, but a network issue prevents the event from reaching the broker. As a result, inventory is never updated.

* **Message succeeds, database fails:**
  The event is sent, but the database transaction fails. This leads to inventory being reserved for a non-existent (ghost) order.

Because the database and the message broker are separate systems, they cannot be wrapped in a single atomic transaction.

## The Solution: Transactional Outbox Pattern

The Outbox Pattern solves this problem by using the service’s own database as a temporary staging area for messages.

### How It Works

1. **Start a Local Transaction**
   The service receives a request and opens a database transaction.

2. **Update Business Data**
   Save the core business data (e.g., the new order).

3. **Write to the Outbox Table**
   Within the same transaction, write the event payload (e.g., the **"OrderCreated"** message) to a dedicated *Outbox* table in the same database.

4. **Commit the Transaction**
   The transaction is committed. Since both operations occur in the same database, this step is atomic—either both succeed or both fail.

5. **Message Relay Process**
   A separate background process monitors the Outbox table. When it finds new entries, it:
   * Sends them to the message broker
   * Marks them as processed (or deletes them)

## Message Relay Strategies

### 1. Polling Publisher

A scheduled job (e.g., running every few seconds) checks the Outbox table for unsent messages, publishes them, and updates their status.

**Pros:**
* Simple to implement
* No additional infrastructure required

**Cons:**
* Constant polling can impact database performance
* Introduces slight delays in message delivery

### 2. Change Data Capture (CDC)

Tools like Debezium read the database’s transaction logs (e.g., PostgreSQL WAL or MySQL binlog). When a new row appears in the Outbox table, the event is streamed to the message broker in near real time.

**Pros:**
* Near real-time event delivery
* No polling load on the database

**Cons:**
* Requires additional infrastructure and setup
* More complex to operate and maintain


