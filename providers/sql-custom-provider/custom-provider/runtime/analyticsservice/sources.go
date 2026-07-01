package analyticsservice

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	kafka "github.com/segmentio/kafka-go"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

//  Kafka consumer 

// consumeKafka reads messages from a Kafka topic and inserts them into the
// typed source table. Each message field is extracted by name from the JSON
// object and coerced to the declared column type before insertion.
func (s *AnalyticsServiceServer) consumeKafka(ctx context.Context, topic, tableName string, schema []*analyticsservicepb.FieldDef) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  s.kafkaBrokers,
		Topic:    topic,
		GroupID:  "analytics-mv-" + tableName,
		MinBytes: 1,
		MaxBytes: 10 << 20,
		MaxWait:  500 * time.Millisecond,
		// CommitInterval 0 disables auto-commit so we commit explicitly after
		// each INSERT. Without this, cancelling the goroutine before the timer
		// fires leaves offsets uncommitted and the next run re-reads messages
		// from scratch, inserting duplicate rows into the source table.
		CommitInterval: 0,
	})
	defer reader.Close()

	cols := make([]string, 0, len(schema)+1)
	placeholders := make([]string, 0, len(schema)+1)
	cols = append(cols, "_topic")
	placeholders = append(placeholders, "$1")
	for i, f := range schema {
		cols = append(cols, pgx.Identifier{f.GetName()}.Sanitize())
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+2))
	}
	insertSQL := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		pgx.Identifier{tableName}.Sanitize(),
		strings.Join(cols, ", "),
		strings.Join(placeholders, ", "))

	log.Printf("[Analytics] Kafka consumer started: topic=%s table=%s", topic, tableName)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[Analytics] kafka read error topic=%s: %v", topic, err)
			time.Sleep(2 * time.Second)
			continue
		}

		var parsed map[string]interface{}
		if err := json.Unmarshal(msg.Value, &parsed); err != nil {
			log.Printf("[Analytics] json unmarshal error topic=%s: %v", topic, err)
		} else {
			args := make([]interface{}, len(schema)+1)
			args[0] = topic
			for i, f := range schema {
				args[i+1] = coerceField(parsed[f.GetName()], f.GetType())
			}
			if _, err := s.db.Exec(ctx, insertSQL, args...); err != nil {
				log.Printf("[Analytics] INSERT error table=%s: %v", tableName, err)
			}
		}

		// Commit after every message regardless of INSERT outcome. This prevents
		// an infinite re-processing loop when a message consistently fails.
		if err := reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			log.Printf("[Analytics] kafka commit error topic=%s: %v", topic, err)
		}
	}
}

//  KV source poll 

// pollKVStore performs a single full scan of a Redis store and upserts every
// entry into the backing state table. It is called synchronously at the start
// of each refresh cycle so that every materialised view in the chain reads the
// current Redis state at the moment of computation.
func (s *AnalyticsServiceServer) pollKVStore(ctx context.Context, kv kvSourceConfig) {
	safe := pgx.Identifier{kv.tableName}.Sanitize()
	upsertSQL := fmt.Sprintf(`
		INSERT INTO %s (key, value, updated_at)
		VALUES ($1, $2, NOW())
		ON CONFLICT (key) DO UPDATE
		  SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`,
		safe)

	var cursor uint64
	for {
		keys, nextCursor, err := kv.client.Scan(ctx, cursor, "*", 100).Result()
		if err != nil {
			log.Printf("[Analytics] KV SCAN error store=%s: %v", kv.storeName, err)
			return
		}
		for _, key := range keys {
			fields, err := kv.client.HGetAll(ctx, key).Result()
			if err != nil || len(fields) == 0 {
				continue
			}
			record := make(map[string]interface{}, len(kv.schema))
			for _, f := range kv.schema {
				record[f.GetName()] = coerceField(fields[f.GetName()], f.GetType())
			}
			valueJSON, err := json.Marshal(record)
			if err != nil {
				log.Printf("[Analytics] KV marshal error store=%s key=%s: %v", kv.storeName, key, err)
				continue
			}
			if _, err := s.db.Exec(ctx, upsertSQL, key, valueJSON); err != nil {
				log.Printf("[Analytics] KV upsert error store=%s key=%s: %v", kv.storeName, key, err)
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			return
		}
	}
}
