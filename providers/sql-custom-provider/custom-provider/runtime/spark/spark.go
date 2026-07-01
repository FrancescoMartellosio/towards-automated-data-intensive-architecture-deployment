package spark

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"
	"os"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	sparkpb "github.com/nitrictech/nitric/core/pkg/proto/spark/v1"
)

type SparkServer struct {
	sparkpb.UnimplementedSparkServer
	db           *pgxpool.Pool
	kafkaBrokers []string

	serverCtx    context.Context
	serverCancel context.CancelFunc
	mu           sync.Mutex
	consumers    map[string]context.CancelFunc
}

func New() (*SparkServer, error) {
	pool, err := connectDB(context.Background())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to DB: %w", err)
	}

	serverCtx, serverCancel := context.WithCancel(context.Background())

	return &SparkServer{
		db:           pool,
		kafkaBrokers: []string{"192.168.1.19:9092"},
		serverCtx:    serverCtx,
		serverCancel: serverCancel,
		consumers:    make(map[string]context.CancelFunc),
	}, nil
}

func (s *SparkServer) Stop() {
	s.serverCancel()
}

func (s *SparkServer) Execute(ctx context.Context, req *sparkpb.SparkExecuteRequest) (*sparkpb.SparkExecuteResponse, error) {
	log.Printf("[DEBUG-GO] Instructions from Request: %+v", req.GetInstructions())

	topic := req.GetTablePattern()
	tableName, viewName := deriveNames(topic)

	log.Printf("[Spark] Execute: cluster=%s pattern=%s", req.GetClusterName(), topic)

	// setup DB usa serverCtx — non il ctx gRPC che muore subito
	if err := s.ensureTable(s.serverCtx, tableName); err != nil {
		return nil, fmt.Errorf("spark: ensureTable: %w", err)
	}
	if err := s.ensureView(s.serverCtx, viewName, tableName, req.GetInstructions()); err != nil {
		return nil, fmt.Errorf("spark: ensureView: %w", err)
	}
	if err := s.ensureTrigger(s.serverCtx, tableName, viewName); err != nil {
		return nil, fmt.Errorf("spark: ensureTrigger: %w", err)
	}

	// stop del consumer precedente se esiste (chiamata ripetuta sullo stesso topic)
	s.mu.Lock()
	if cancel, exists := s.consumers[topic]; exists {
		cancel()
	}
	consumerCtx, consumerCancel := context.WithCancel(s.serverCtx)
	s.consumers[topic] = consumerCancel
	s.mu.Unlock()

	// consumerCtx vive con serverCtx — indipendente dal ctx gRPC
	go s.subscribeAndStore(consumerCtx, topic, tableName)

	return &sparkpb.SparkExecuteResponse{Value: 1.0, Error: ""}, nil
}


// helper function to create a connection pool to the postgresql container
func connectDB(ctx context.Context) (*pgxpool.Pool, error) {
    dsn := os.Getenv("SPARK_DB_DSN")
    if dsn == "" {
        dsn = "postgres://nitric:password@172.17.0.1:5432/state_db"
    }
    pool, err := pgxpool.New(ctx, dsn)
    if err != nil {
        return nil, fmt.Errorf("connessione DB fallita: %w", err)
    }
    if err := pool.Ping(ctx); err != nil {
        return nil, fmt.Errorf("ping DB fallito: %w", err)
    }
    return pool, nil
}

func deriveNames(pattern string) (tableName, viewName string) {
	safe := strings.NewReplacer(":", "_", "*", "", "-", "_", ".", "_")
	base := strings.Trim(safe.Replace(pattern), "_")
	return base, base + "_view"
}

// ── Step 1: tabella con schema fisso ─────────────────────────────────────────

// Schema fisso: non dipende dal tipo di dato.
// I dati specifici vivono dentro payload JSONB — puoi estrarre campi con ->> in SQL.
const createTableSQL = `
CREATE TABLE IF NOT EXISTS %s (
    id          BIGSERIAL    PRIMARY KEY,
    inserted_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    topic       TEXT         NOT NULL,
    payload     JSONB        NOT NULL
)`

func (s *SparkServer) ensureTable(ctx context.Context, tableName string) error {
	safeTable := pgx.Identifier{tableName}.Sanitize()
	_, err := s.db.Exec(ctx, fmt.Sprintf(createTableSQL, safeTable))
	return err
}

// ── Step 2: materialized view dalle istruzioni ────────────────────────────────
func (s *SparkServer) ensureView(ctx context.Context, viewName, tableName string, instructions []*sparkpb.SparkInstruction) error {
	query, err := buildViewQuery(tableName, instructions)
	if err != nil {
		return err
	}

	safeView := pgx.Identifier{viewName}.Sanitize()

	// DROP + CREATE: le istruzioni possono cambiare ad ogni chiamata
	dropSQL := fmt.Sprintf("DROP MATERIALIZED VIEW IF EXISTS %s", safeView)
	createSQL := fmt.Sprintf("CREATE MATERIALIZED VIEW %s AS %s", safeView, query)

	if _, err := s.db.Exec(ctx, dropSQL); err != nil {
		return fmt.Errorf("drop view: %w", err)
	}
	if _, err := s.db.Exec(ctx, createSQL); err != nil {
		return fmt.Errorf("create view: %w", err)
	}
	return nil
}

// buildViewQuery traduce []SparkInstruction in una SELECT su tableName.
// Tutti i campi vengono estratti dal JSONB con payload->>'campo'.
func buildViewQuery(tableName string, instructions []*sparkpb.SparkInstruction) (string, error) {
	safeTable := pgx.Identifier{tableName}.Sanitize()

	selects := []string{"id", "inserted_at", "topic"}
	wheres := []string{}
	groups := []string{}
	havings := []string{}

	for _, inst := range instructions {
		switch a := inst.Action.(type) {

		case *sparkpb.SparkInstruction_Filter:
			col := fmt.Sprintf("payload->>'%s'", a.Filter.Column)
			op := sanitizeOperator(a.Filter.Operator)
			wheres = append(wheres, fmt.Sprintf("%s %s '%s'", col, op, a.Filter.Value))

		case *sparkpb.SparkInstruction_Sum:
			col := fmt.Sprintf("payload->>'%s'", a.Sum.Column)
			alias := fmt.Sprintf("sum_%s", a.Sum.Column)
			selects = append(selects, fmt.Sprintf("SUM((%s)::numeric) AS %s", col, alias))

		case *sparkpb.SparkInstruction_GroupBy:
			for _, c := range a.GroupBy.Columns {
				jsonCol := fmt.Sprintf("payload->>'%s'", c)
				selects = append(selects, jsonCol)
				groups = append(groups, jsonCol)
			}

		case *sparkpb.SparkInstruction_Map:
			// Esempio: MULTIPLY → cast numerici e moltiplicazione
			col := fmt.Sprintf("payload->>'%s'", a.Map.Column)
			switch strings.ToUpper(a.Map.Operator) {
			case "MULTIPLY":
				selects = append(selects, fmt.Sprintf("((%s)::numeric * %s) AS mapped_%s", col, a.Map.Value, a.Map.Column))
			case "UPPERCASE":
				selects = append(selects, fmt.Sprintf("UPPER(%s) AS mapped_%s", col, a.Map.Column))
			}

		case *sparkpb.SparkInstruction_MapToState:
			// MapToState viene gestito separatamente (upsert su tabella di stato)
			// qui lo saltiamo nella view
			log.Printf("[Spark] MapToState rilevato — gestito fuori dalla view")
		}
	}

	sql := fmt.Sprintf("SELECT %s FROM %s", strings.Join(selects, ", "), safeTable)
	if len(wheres) > 0 {
		sql += " WHERE " + strings.Join(wheres, " AND ")
	}
	if len(groups) > 0 {
		sql += " GROUP BY " + strings.Join(groups, ", ")
	}
	if len(havings) > 0 {
		sql += " HAVING " + strings.Join(havings, " AND ")
	}
	return sql, nil
}

// sanitizeOperator ammette solo operatori sicuri, blocca injection.
func sanitizeOperator(op string) string {
	allowed := map[string]string{
		"eq": "=", "neq": "!=",
		"gt": ">", "gte": ">=",
		"lt": "<", "lte": "<=",
	}
	if safe, ok := allowed[strings.ToLower(op)]; ok {
		return safe
	}
	return "=" // fallback sicuro
}


// ── Step 3: trigger per refresh automatico ────────────────────────────────────

// Il trigger chiama una funzione PL/pgSQL che esegue REFRESH MATERIALIZED VIEW.
// REFRESH è sincrono: ogni INSERT attende il completamento.
// Per volumi alti valuta REFRESH CONCURRENTLY (richiede indice UNIQUE sulla view).
func (s *SparkServer) ensureTrigger(ctx context.Context, tableName, viewName string) error {
	safeTable := pgx.Identifier{tableName}.Sanitize()
	safeView := pgx.Identifier{viewName}.Sanitize()
	fnName := tableName + "_refresh_fn"
	triggerName := tableName + "_refresh_trg"

	fnSQL := fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			REFRESH MATERIALIZED VIEW %s;
			RETURN NEW;
		END;
		$$`, pgx.Identifier{fnName}.Sanitize(), safeView)

	trigSQL := fmt.Sprintf(`
		DO $$ BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_trigger
				WHERE tgname = '%s' AND tgrelid = '%s'::regclass
			) THEN
				CREATE TRIGGER %s
				AFTER INSERT ON %s
				FOR EACH STATEMENT EXECUTE FUNCTION %s();
			END IF;
		END $$`,
		triggerName, tableName,
		pgx.Identifier{triggerName}.Sanitize(),
		safeTable,
		pgx.Identifier{fnName}.Sanitize(),
	)

	if _, err := s.db.Exec(ctx, fnSQL); err != nil {
		return fmt.Errorf("crea funzione trigger: %w", err)
	}
	if _, err := s.db.Exec(ctx, trigSQL); err != nil {
		return fmt.Errorf("crea trigger: %w", err)
	}
	return nil
}


// ── Kafka consumer ────────────────────────────────────────────────────────────
func (s *SparkServer) subscribeAndStore(ctx context.Context, topic, tableName string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        s.kafkaBrokers,
		Topic:          topic,
		GroupID:        "spark-" + tableName, // consumer group per-topic
		MinBytes:       1,
		MaxBytes:       10 << 20, // 10 MB
		MaxWait:        500 * time.Millisecond,
		CommitInterval: time.Second, // commit asincrono ogni secondo
	})
	defer func() {
		if err := reader.Close(); err != nil {
			log.Printf("[Spark] errore chiusura reader topic=%s: %v", topic, err)
		}
	}()

	log.Printf("[Spark] consumer avviato: topic=%s table=%s", topic, tableName)

	safeTable := pgx.Identifier{tableName}.Sanitize()
	insertSQL := fmt.Sprintf(
		`INSERT INTO %s (topic, payload) VALUES ($1, $2)`,
		safeTable,
	)

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			// ctx cancellato = shutdown normale
			if ctx.Err() != nil {
                log.Printf("[Spark] consumer fermato: topic=%s motivo=%v", topic, ctx.Err())
                return
            }
			log.Printf("[Spark] errore lettura Kafka topic=%s: %v", topic, err)
			time.Sleep(2 * time.Second) // backoff prima di riprovare
			continue
		}

		if err := s.storeMessage(ctx, insertSQL, topic, msg.Value); err != nil {
			log.Printf("[Spark] errore INSERT topic=%s offset=%d: %v", topic, msg.Offset, err)
			// non interrompiamo il loop: logghiamo e andiamo avanti
		}
	}
}

// storeMessage valida il JSON e inserisce nella tabella.
func (s *SparkServer) storeMessage(ctx context.Context, insertSQL, topic string, value []byte) error {
	// Verifica che il payload sia JSON valido prima dell'INSERT
	if !json.Valid(value) {
		return fmt.Errorf("payload non è JSON valido (topic=%s): %s", topic, string(value))
	}

	_, err := s.db.Exec(ctx, insertSQL, topic, value)
	return err
}
