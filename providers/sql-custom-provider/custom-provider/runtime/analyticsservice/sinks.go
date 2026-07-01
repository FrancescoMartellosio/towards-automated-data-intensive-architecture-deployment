package analyticsservice

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5"
	kafka "github.com/segmentio/kafka-go"
)

// internalCols are bookkeeping columns added by the provider that must not
// appear in the JSON payloads published to Kafka.
var internalCols = map[string]struct{}{
	"_id": {}, "_inserted_at": {}, "_topic": {},
}

func stripInternalCols(raw []byte) []byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return raw
	}
	for k := range internalCols {
		delete(m, k)
	}
	out, err := json.Marshal(m)
	if err != nil {
		return raw
	}
	return out
}

//  Kafka producer (stream sink) 

// produceSinkToKafka publishes rows from a sink view to a Kafka topic.
//
// When the view exposes an _id column (e.g. after Filter, Derive, Window) it
// operates as a delta publisher: only rows with _id > last cursor are sent, and
// the cursor advances after each successful batch. This prevents re-sending
// historical events on every refresh cycle.
//
// When _id is absent (e.g. after Aggregate) it falls back to publishing the
// full current snapshot, which is the correct semantic for rolled-up results.
func (s *AnalyticsServiceServer) produceSinkToKafka(ctx context.Context, sink *sinkConfig) error {
	safe := pgx.Identifier{sink.viewName}.Sanitize()

	// hasIDCol and cursor are initialised in startPipeline; this branch is a
	// safety fallback for any sink that was somehow not initialised (no cursor
	// reset here — that would swallow the event that triggered this call).
	if sink.hasIDCol == nil {
		_, err := s.db.Exec(ctx, fmt.Sprintf(`SELECT "_id" FROM %s LIMIT 0`, safe))
		has := err == nil
		sink.hasIDCol = &has
	}

	writer := sink.writer

	if *sink.hasIDCol {
		// Delta path: only new rows since the last publish cursor.
		rows, err := s.db.Query(ctx,
			fmt.Sprintf(`SELECT row_to_json(t), ("_id")::bigint FROM %s t WHERE "_id" > $1 ORDER BY "_id"`, safe),
			sink.cursor)
		if err != nil {
			return fmt.Errorf("query sink view %s: %w", sink.viewName, err)
		}
		defer rows.Close()

		var msgs []kafka.Message
		var maxID int64 = sink.cursor
		for rows.Next() {
			var rowJSON []byte
			var rowID int64
			if err := rows.Scan(&rowJSON, &rowID); err != nil {
				continue
			}
			msgs = append(msgs, kafka.Message{Value: stripInternalCols(rowJSON)})
			if rowID > maxID {
				maxID = rowID
			}
		}
		if len(msgs) > 0 {
			if err := writer.WriteMessages(ctx, msgs...); err != nil {
				return fmt.Errorf("write to kafka topic %s: %w", sink.kafkaTopic, err)
			}
			log.Printf("[Analytics] produced %d new rows to topic=%s (cursor %d→%d)", len(msgs), sink.kafkaTopic, sink.cursor, maxID)
			sink.cursor = maxID
		}
	} else {
		// Snapshot path: publish the full current result (correct for aggregates).
		rows, err := s.db.Query(ctx, fmt.Sprintf("SELECT row_to_json(t) FROM %s t", safe))
		if err != nil {
			return fmt.Errorf("query sink view %s: %w", sink.viewName, err)
		}
		defer rows.Close()

		var msgs []kafka.Message
		for rows.Next() {
			var rowJSON []byte
			if err := rows.Scan(&rowJSON); err != nil {
				continue
			}
			msgs = append(msgs, kafka.Message{Value: rowJSON})
		}
		if len(msgs) > 0 {
			if err := writer.WriteMessages(ctx, msgs...); err != nil {
				return fmt.Errorf("write to kafka topic %s: %w", sink.kafkaTopic, err)
			}
			log.Printf("[Analytics] produced %d rows (snapshot) to topic=%s", len(msgs), sink.kafkaTopic)
		}
	}
	return nil
}

//  Redis producer (KV sink) 

func (s *AnalyticsServiceServer) produceKVSink(ctx context.Context, sink *sinkConfig) error {
	client := sink.kvClient

	safe := pgx.Identifier{sink.viewName}.Sanitize()
	rows, err := s.db.Query(ctx, fmt.Sprintf("SELECT row_to_json(t) FROM %s t", safe))
	if err != nil {
		return fmt.Errorf("query KV sink view %s: %w", sink.viewName, err)
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		var rowJSON []byte
		if err := rows.Scan(&rowJSON); err != nil {
			continue
		}
		var fields map[string]interface{}
		if err := json.Unmarshal(rowJSON, &fields); err != nil {
			continue
		}
		var key string
		if _, ok := fields["_id"]; ok {
			// Regular MV row: scope under the store name.
			key = fmt.Sprintf("%s:%v", sink.kvStore, fields["_id"])
		} else if keyVal, ok := fields["key"]; ok {
			// State-table row (from map_to_state): the "key" column holds the
			// logical document key. Use it directly so the Nitric KV service
			// can read it back with kv.get(key). Strip internal columns before
			// writing so only the application-visible value reaches Redis.
			key = fmt.Sprintf("%v", keyVal)
			delete(fields, "key")
			delete(fields, "updated_at")
		} else {
			key = fmt.Sprintf("%s:%x", sink.kvStore, rowJSON)
		}
		if err := client.HSet(ctx, key, fields).Err(); err != nil {
			log.Printf("[Analytics] KV HSET error store=%s key=%s: %v", sink.kvStore, key, err)
			continue
		}
		count++
	}
	if count > 0 {
		log.Printf("[Analytics] produced %d rows to KV store=%s", count, sink.kvStore)
	}
	return nil
}
