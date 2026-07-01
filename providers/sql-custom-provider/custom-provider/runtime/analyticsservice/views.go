package analyticsservice

import (
	"fmt"
	"log"
	"strings"

	"github.com/jackc/pgx/v5"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

//  Materialized view creation 

func (s *AnalyticsServiceServer) ensureStepMV(mvName, inputRelation string, step *analyticsservicepb.Step, tsCol string) error {
	if step.GetMapToState() != nil {
		return nil
	}
	// For Select steps check whether the input relation exposes _id so we can
	// propagate it into the MV and keep the cursor-based delta path working.
	// information_schema.columns does not cover materialized views, so we query
	// pg_attribute directly which works for tables, views, and MVs alike.
	hasIDCol := false
	if step.GetSelect() != nil {
		var cnt int
		if err := s.db.QueryRow(s.serverCtx, `
			SELECT COUNT(*) FROM pg_attribute a
			JOIN pg_class c ON a.attrelid = c.oid
			JOIN pg_namespace n ON c.relnamespace = n.oid
			WHERE n.nspname = 'public'
			  AND c.relname = $1
			  AND a.attname = '_id'
			  AND a.attnum > 0
			  AND NOT a.attisdropped`,
			inputRelation).Scan(&cnt); err == nil {
			hasIDCol = cnt > 0
		}
	}
	query, err := buildStepQuery(inputRelation, step, tsCol, hasIDCol)
	if err != nil {
		return err
	}
	safeMV := pgx.Identifier{mvName}.Sanitize()
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf("DROP MATERIALIZED VIEW IF EXISTS %s CASCADE", safeMV)); err != nil {
		return fmt.Errorf("drop MV %s: %w", mvName, err)
	}
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf("CREATE MATERIALIZED VIEW %s AS %s", safeMV, query)); err != nil {
		return fmt.Errorf("create MV %s: %w", mvName, err)
	}
	log.Printf("[Analytics] MV created: %s AS %s", mvName, query)
	return nil
}

// ensureJoinMV creates a JOIN materialized view over two typed input relations.
// It selects all columns from the left side, then each declared user column from
// the right side — excluding the right's internal _id / _inserted_at / _topic
// columns to avoid duplicate-column errors. Left and right user column names
// must not overlap.
func (s *AnalyticsServiceServer) ensureJoinMV(
	mvName, leftRel, rightRel string,
	j *analyticsservicepb.Join,
	rightSchema []*analyticsservicepb.FieldDef,
) error {
	safeLeft := pgx.Identifier{leftRel}.Sanitize()
	safeRight := pgx.Identifier{rightRel}.Sanitize()

	leftKey := fmt.Sprintf("l.%s", pgx.Identifier{j.GetLeftKey()}.Sanitize())
	rightKey := fmt.Sprintf("r.%s", pgx.Identifier{j.GetRightKey()}.Sanitize())

	var query string
	if j.GetJoinType() == analyticsservicepb.JoinType_LEFT_SEMI {
		// PostgreSQL has no native SEMI JOIN syntax.
		// EXISTS subquery is semantically equivalent: returns only left-side rows
		// where at least one matching right-side row exists, with no duplication.
		query = fmt.Sprintf(
			"SELECT l.* FROM %s l WHERE EXISTS (SELECT 1 FROM %s r WHERE %s = %s)",
			safeLeft, safeRight, leftKey, rightKey,
		)
	} else {
		selList := "l.*"
		if len(rightSchema) > 0 {
			rightCols := make([]string, 0, len(rightSchema))
			for _, f := range rightSchema {
				rightCols = append(rightCols, fmt.Sprintf("r.%s", pgx.Identifier{f.GetName()}.Sanitize()))
			}
			selList += ", " + strings.Join(rightCols, ", ")
		}
		query = fmt.Sprintf("SELECT %s FROM %s l %s JOIN %s r ON %s = %s",
			selList, safeLeft, joinTypeToSQL(j.GetJoinType()), safeRight, leftKey, rightKey)
	}

	safeMV := pgx.Identifier{mvName}.Sanitize()
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf("DROP MATERIALIZED VIEW IF EXISTS %s CASCADE", safeMV)); err != nil {
		return fmt.Errorf("drop join MV %s: %w", mvName, err)
	}
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf("CREATE MATERIALIZED VIEW %s AS %s", safeMV, query)); err != nil {
		return fmt.Errorf("create join MV %s: %w", mvName, err)
	}
	log.Printf("[Analytics] Join MV created: %s (%s JOIN on %s=%s)", mvName, joinTypeToSQL(j.GetJoinType()), j.GetLeftKey(), j.GetRightKey())
	return nil
}

// ensureDeltaTable sets up the two tables needed for an ISTREAM or DSTREAM node.
// The output table accumulates delta rows (with _id and _inserted_at for cursor
// compatibility). The shadow table holds the previous snapshot of the predecessor
// relation so that set-difference can identify what changed. Both tables are
// created with the same column layout as the predecessor relation.
// predCols is returned so the caller can cache it in the deltaNode.
func (s *AnalyticsServiceServer) ensureDeltaTable(name, shadowName, predRelation string) ([]string, error) {
	safeName := pgx.Identifier{name}.Sanitize()
	safeShadow := pgx.Identifier{shadowName}.Sanitize()
	safePred := pgx.Identifier{predRelation}.Sanitize()

	// Discover the predecessor's column list from the catalogue.
	rows, err := s.db.Query(s.serverCtx, `
		SELECT column_name FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = $1
		  AND column_name NOT IN ('_id', '_inserted_at', '_topic')
		ORDER BY ordinal_position`, predRelation)
	if err != nil {
		return nil, fmt.Errorf("query columns of %s: %w", predRelation, err)
	}
	var predCols []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, err
		}
		predCols = append(predCols, col)
	}
	rows.Close()

	// Output table: predecessor columns + _id bigserial + _inserted_at.
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s AS SELECT * FROM %s LIMIT 0`, safeName, safePred,
	)); err != nil {
		return nil, fmt.Errorf("create delta table %s: %w", name, err)
	}
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf(
		`ALTER TABLE %s ADD COLUMN IF NOT EXISTS _id BIGSERIAL PRIMARY KEY`, safeName,
	)); err != nil {
		return nil, fmt.Errorf("add _id to %s: %w", name, err)
	}
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf(
		`ALTER TABLE %s ADD COLUMN IF NOT EXISTS _inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`, safeName,
	)); err != nil {
		return nil, fmt.Errorf("add _inserted_at to %s: %w", name, err)
	}

	// Shadow table: predecessor columns only (no extra bookkeeping columns).
	if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s AS SELECT * FROM %s LIMIT 0`, safeShadow, safePred,
	)); err != nil {
		return nil, fmt.Errorf("create shadow table %s: %w", shadowName, err)
	}

	log.Printf("[Analytics] delta tables ready: %s (shadow: %s, pred: %s)", name, shadowName, predRelation)
	return predCols, nil
}

func joinTypeToSQL(jt analyticsservicepb.JoinType) string {
	switch jt {
	case analyticsservicepb.JoinType_LEFT, analyticsservicepb.JoinType_LEFT_SEMI:
		return "LEFT"
	case analyticsservicepb.JoinType_FULL, analyticsservicepb.JoinType_FULL_OUTER:
		return "FULL OUTER"
	default:
		return "INNER"
	}
}

//  Step query builder 

// buildStepQuery translates a logical Step into a PostgreSQL SELECT.
// All column references are plain quoted identifiers — the declared schema
// guarantees the column types so no JSONB extraction or text-to-numeric casts
// on column refs are needed.
//
// hasIDCol must be true when the input relation exposes a "_id" column. For
// Select steps this causes "_id" to be prepended to the output column list so
// that downstream sinks can use cursor-based deduplication (delta path) instead
// of re-emitting the full snapshot on every trigger.  Pass false when calling
// from contexts that do not create real MVs (e.g. Plan).
func buildStepQuery(input string, step *analyticsservicepb.Step, tsCol string, hasIDCol bool) (string, error) {
	safeInput := pgx.Identifier{input}.Sanitize()

	switch op := step.GetOperation().(type) {

	case *analyticsservicepb.Step_Filter:
		pred, err := exprToSQL(op.Filter.GetPredicate())
		if err != nil {
			return "", fmt.Errorf("filter predicate: %w", err)
		}
		return fmt.Sprintf("SELECT * FROM %s WHERE %s", safeInput, pred), nil

	case *analyticsservicepb.Step_Select:
		cols := make([]string, 0, len(op.Select.GetColumns())+1)
		userSelectedID := false
		for _, c := range op.Select.GetColumns() {
			if c == "_id" {
				userSelectedID = true
			}
			cols = append(cols, pgx.Identifier{c}.Sanitize())
		}
		if len(cols) == 0 {
			cols = []string{"*"}
		} else if hasIDCol && !userSelectedID {
			// Propagate _id so the sink can use the cursor-based delta path and
			// avoid re-publishing the full snapshot on every trigger fire.
			cols = append([]string{`"_id"`}, cols...)
		}
		return fmt.Sprintf("SELECT %s FROM %s", strings.Join(cols, ", "), safeInput), nil

	case *analyticsservicepb.Step_Derive:
		exprs := []string{"*"}
		for _, de := range op.Derive.GetExpressions() {
			sql, err := exprToSQL(de.GetTransform())
			if err != nil {
				return "", fmt.Errorf("derive expression: %w", err)
			}
			exprs = append(exprs, fmt.Sprintf("%s AS %s", sql, pgx.Identifier{de.GetOutputColumn()}.Sanitize()))
		}
		return fmt.Sprintf("SELECT %s FROM %s", strings.Join(exprs, ", "), safeInput), nil

	case *analyticsservicepb.Step_Aggregate:
		agg := op.Aggregate
		selCols := make([]string, 0)
		groupCols := make([]string, 0)
		for _, col := range agg.GetGroupBy() {
			safe := pgx.Identifier{col}.Sanitize()
			selCols = append(selCols, safe)
			groupCols = append(groupCols, safe)
		}
		for _, ae := range agg.GetAggs() {
			aggSQL, err := aggExprToSQL(ae, tsCol)
			if err != nil {
				return "", err
			}
			selCols = append(selCols, fmt.Sprintf("%s AS %s", aggSQL, pgx.Identifier{ae.GetOutputName()}.Sanitize()))
		}
		if len(selCols) == 0 {
			selCols = []string{"COUNT(*) AS count_all"}
		}
		q := fmt.Sprintf("SELECT %s FROM %s", strings.Join(selCols, ", "), safeInput)
		if len(groupCols) > 0 {
			q += " GROUP BY " + strings.Join(groupCols, ", ")
		}
		return q, nil

	case *analyticsservicepb.Step_Window:
		w := op.Window
		if w.GetSlide() != "" {
			return "", fmt.Errorf(
				"sliding windows (slide=%q) are not supported by the PostgreSQL Materialised View engine: "+
					"overlapping windows require a LATERAL cross-join with generate_series, "+
					"which is impractical for materialised views. Use Spark Streaming instead.",
				w.GetSlide(),
			)
		}
		timeCol := pgx.Identifier{w.GetTimeColumn()}.Sanitize()
		winStart, err := buildTumblingWindowExpr(timeCol, w.GetDuration())
		if err != nil {
			return "", fmt.Errorf("window step: %w", err)
		}
		return fmt.Sprintf(
			"SELECT *, %s AS window_start, (%s) + INTERVAL '%s' AS window_end FROM %s",
			winStart, winStart, w.GetDuration(), safeInput,
		), nil

	case *analyticsservicepb.Step_MapToData:
		return fmt.Sprintf("SELECT * FROM %s", safeInput), nil

	case *analyticsservicepb.Step_MapToState:
		return "", nil

	case *analyticsservicepb.Step_Join:
		return "", fmt.Errorf("Join step must be handled by ensureJoinMV, not buildStepQuery")

	default:
		return fmt.Sprintf("SELECT * FROM %s", safeInput), nil
	}
}
