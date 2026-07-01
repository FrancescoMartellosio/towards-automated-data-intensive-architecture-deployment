package analyticsservice

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

// applyStateSink reads from the predecessor view and upserts rows into the
// corresponding state table using the declared StateOperation semantics.
//

func (s *AnalyticsServiceServer) applyStateSink(ctx context.Context, ss stateSink) error {
	safeSource := pgx.Identifier{ss.sourceView}.Sanitize()
	safeDest := pgx.Identifier{ss.tableName}.Sanitize()
	keyRef := pgx.Identifier{ss.keyCol}.Sanitize()
	rawVal := pgx.Identifier{ss.valueCol}.Sanitize() // bare column, used in aggregates

	// cteSelect is the SELECT inside the WITH src AS (...) CTE.
	// It must produce exactly two columns: _key and _val.
	// onConflict is the ON CONFLICT DO UPDATE clause for the final INSERT.
	var cteSelect, onConflict string

	switch ss.operation {
	case analyticsservicepb.StateOperation_REPLACE,
		analyticsservicepb.StateOperation_STATE_OPERATION_UNSPECIFIED:
		// Keep the most-recently inserted value per key within this refresh
		// window. DISTINCT ON is PostgreSQL-specific and requires the ORDER BY
		// to start with the same column(s).
		cteSelect = fmt.Sprintf(
			`SELECT DISTINCT ON (%[1]s) %[1]s AS _key, %[2]s AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL
			 ORDER BY %[1]s, "_inserted_at" DESC NULLS LAST`,
			keyRef, rawVal, safeSource)
		onConflict = `ON CONFLICT (key) DO UPDATE
			SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`

	case analyticsservicepb.StateOperation_INCREMENT:
		cteSelect = fmt.Sprintf(
			`SELECT %[1]s AS _key, SUM(%[2]s) AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL GROUP BY %[1]s`,
			keyRef, rawVal, safeSource)
		onConflict = fmt.Sprintf(
			`ON CONFLICT (key) DO UPDATE
			 SET value = to_jsonb((%s.value::numeric) + (EXCLUDED.value::numeric)),
			     updated_at = EXCLUDED.updated_at`, safeDest)

	case analyticsservicepb.StateOperation_DECREMENT:
		cteSelect = fmt.Sprintf(
			`SELECT %[1]s AS _key, SUM(%[2]s) AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL GROUP BY %[1]s`,
			keyRef, rawVal, safeSource)
		onConflict = fmt.Sprintf(
			`ON CONFLICT (key) DO UPDATE
			 SET value = to_jsonb((%s.value::numeric) - (EXCLUDED.value::numeric)),
			     updated_at = EXCLUDED.updated_at`, safeDest)

	case analyticsservicepb.StateOperation_MAXIMUM:
		cteSelect = fmt.Sprintf(
			`SELECT %[1]s AS _key, MAX(%[2]s) AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL GROUP BY %[1]s`,
			keyRef, rawVal, safeSource)
		onConflict = fmt.Sprintf(
			`ON CONFLICT (key) DO UPDATE
			 SET value = CASE WHEN (%[1]s.value::numeric) < (EXCLUDED.value::numeric)
			                  THEN EXCLUDED.value ELSE %[1]s.value END,
			     updated_at = EXCLUDED.updated_at`, safeDest)

	case analyticsservicepb.StateOperation_MINIMUM:
		cteSelect = fmt.Sprintf(
			`SELECT %[1]s AS _key, MIN(%[2]s) AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL GROUP BY %[1]s`,
			keyRef, rawVal, safeSource)
		onConflict = fmt.Sprintf(
			`ON CONFLICT (key) DO UPDATE
			 SET value = CASE WHEN (%[1]s.value::numeric) > (EXCLUDED.value::numeric)
			                  THEN EXCLUDED.value ELSE %[1]s.value END,
			     updated_at = EXCLUDED.updated_at`, safeDest)

	case analyticsservicepb.StateOperation_COLLECT:
		// jsonb_agg pre-aggregates all values for the same key into an array,
		// so EXCLUDED.value is always a JSON array here.
		cteSelect = fmt.Sprintf(
			`SELECT %[1]s AS _key, jsonb_agg(%[2]s) AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL GROUP BY %[1]s`,
			keyRef, rawVal, safeSource)
		onConflict = fmt.Sprintf(
			`ON CONFLICT (key) DO UPDATE
			 SET value = CASE jsonb_typeof(%[1]s.value)
			               WHEN 'array' THEN %[1]s.value || EXCLUDED.value
			               ELSE EXCLUDED.value
			             END,
			     updated_at = EXCLUDED.updated_at`, safeDest)

	default:
		log.Printf("[Analytics] unsupported StateOperation %v, using REPLACE", ss.operation)
		cteSelect = fmt.Sprintf(
			`SELECT DISTINCT ON (%[1]s) %[1]s AS _key, %[2]s AS _val
			 FROM %[3]s WHERE %[1]s IS NOT NULL
			 ORDER BY %[1]s, "_inserted_at" DESC NULLS LAST`,
			keyRef, rawVal, safeSource)
		onConflict = `ON CONFLICT (key) DO UPDATE
			SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`
	}

	upsertSQL := fmt.Sprintf(`
		WITH src AS (%s)
		INSERT INTO %s (key, value, updated_at)
		SELECT _key, to_jsonb(_val), NOW() FROM src
		%s`,
		cteSelect, safeDest, onConflict)

	_, err := s.db.Exec(ctx, upsertSQL)
	return err
}
