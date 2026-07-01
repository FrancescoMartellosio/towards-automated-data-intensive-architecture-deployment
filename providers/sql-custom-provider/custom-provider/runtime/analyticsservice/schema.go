package analyticsservice

import (
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)


func fieldTypeToSQL(ft analyticsservicepb.FieldType) string {
	switch ft {
	case analyticsservicepb.FieldType_DOUBLE:
		return "DOUBLE PRECISION"
	case analyticsservicepb.FieldType_LONG:
		return "BIGINT"
	case analyticsservicepb.FieldType_STRING:
		return "TEXT"
	case analyticsservicepb.FieldType_BOOLEAN:
		return "BOOLEAN"
	case analyticsservicepb.FieldType_TIMESTAMP:
		return "TIMESTAMPTZ"
	default:
		return "TEXT"
	}
}

// coerceField converts a value decoded from JSON or a Redis string into the Go
// type that pgx maps to the declared PostgreSQL column type.
func coerceField(v interface{}, ft analyticsservicepb.FieldType) interface{} {
	if v == nil {
		return nil
	}
	switch ft {
	case analyticsservicepb.FieldType_DOUBLE:
		switch val := v.(type) {
		case float64:
			return val
		case string:
			f, _ := strconv.ParseFloat(val, 64)
			return f
		}
	case analyticsservicepb.FieldType_LONG:
		switch val := v.(type) {
		case float64:
			return int64(val)
		case string:
			n, _ := strconv.ParseInt(val, 10, 64)
			return n
		}
	case analyticsservicepb.FieldType_STRING:
		if s, ok := v.(string); ok {
			return s
		}
		return fmt.Sprintf("%v", v)
	case analyticsservicepb.FieldType_BOOLEAN:
		switch val := v.(type) {
		case bool:
			return val
		case string:
			return val == "true" || val == "1"
		case float64:
			return val != 0
		}
	case analyticsservicepb.FieldType_TIMESTAMP:
		if s, ok := v.(string); ok {
			for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
				if t, err := time.Parse(layout, s); err == nil {
					return t
				}
			}
		}
	}
	return v
}


// createStreamTable creates the append-only event table used by
// Kafka sources and Kafka handoff channels. Three internal bookkeeping columns
// are added alongside the user-declared typed columns.
func (s *AnalyticsServiceServer) createStreamTable(tableName string, schema []*analyticsservicepb.FieldDef) error {
	userCols := make([]string, 0, len(schema))
	for _, f := range schema {
		userCols = append(userCols, fmt.Sprintf(
			"    %s %s",
			pgx.Identifier{f.GetName()}.Sanitize(),
			fieldTypeToSQL(f.GetType()),
		))
	}

	var createSQL string
	if len(userCols) > 0 {
		createSQL = fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (\n"+
				"    _id          BIGSERIAL    PRIMARY KEY,\n"+
				"    _inserted_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),\n"+
				"    _topic       TEXT         NOT NULL,\n"+
				"%s\n)",
			pgx.Identifier{tableName}.Sanitize(),
			strings.Join(userCols, ",\n"),
		)
	} else {
		createSQL = fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (\n"+
				"    _id          BIGSERIAL    PRIMARY KEY,\n"+
				"    _inserted_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),\n"+
				"    _topic       TEXT         NOT NULL\n)",
			pgx.Identifier{tableName}.Sanitize(),
		)
	}

	if _, err := s.db.Exec(s.serverCtx, createSQL); err != nil {
		return fmt.Errorf("create stream table %s: %w", tableName, err)
	}
	log.Printf("[Analytics] stream source table ready: %s (%d columns)", tableName, len(schema))
	return nil
}

const stateTableSQL = `
CREATE TABLE IF NOT EXISTS %s (
    key        TEXT         PRIMARY KEY,
    value      JSONB        NOT NULL,
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
)`

func (s *AnalyticsServiceServer) ensureStateTable(tableName string) error {
	safe := pgx.Identifier{tableName}.Sanitize()
	_, err := s.db.Exec(s.serverCtx, fmt.Sprintf(stateTableSQL, safe))
	return err
}
