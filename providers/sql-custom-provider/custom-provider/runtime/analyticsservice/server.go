package analyticsservice

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	cron "github.com/robfig/cron/v3"
	kafka "github.com/segmentio/kafka-go"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)


type AnalyticsServiceServer struct {
	analyticsservicepb.UnimplementedAnalyticsServiceServer

	db           *pgxpool.Pool
	kafkaBrokers []string

	serverCtx    context.Context
	serverCancel context.CancelFunc

	mu        sync.Mutex
	pipelines map[string]*runningPipeline
}

// itemSchedule holds the refresh cadence for one pipeline item.
// Exactly one of interval or cronSched is non-zero; both zero means the item
// refreshes on every trigger or tick (trigger-based pipelines only).
type itemSchedule struct {
	interval  time.Duration
	cronSched cron.Schedule // non-nil only when a cron expression was declared
}

func (is itemSchedule) hasSchedule() bool {
	return is.interval > 0 || is.cronSched != nil
}

// nextFireAfter returns the earliest time this item should next run after t.
func (is itemSchedule) nextFireAfter(t time.Time) time.Time {
	if is.cronSched != nil {
		return is.cronSched.Next(t)
	}
	if is.interval > 0 {
		return t.Add(is.interval)
	}
	return t // no schedule → fire immediately
}

// scheduledMV pairs a materialized view name with its per-incoming-edge
// refresh cadence (interval or cron). lastRun is the zero value until the
// first refresh.
type scheduledMV struct {
	name    string
	sched   itemSchedule
	lastRun time.Time
}

type kvSourceConfig struct {
	storeName string
	tableName string
	schema    []*analyticsservicepb.FieldDef
	client    *redis.Client
	sched     itemSchedule
	lastRun   time.Time
}

type runningPipeline struct {
	cancel        context.CancelFunc
	refreshChain  []scheduledMV // scheduled step MVs -> refreshed by the timer loop
	triggerChain  []string      // unscheduled step MVs reachable from source tables -> refreshed on INSERT
	triggerTables []string      // source tables to install AFTER INSERT triggers on
	deltaChain    []deltaNode   // ISTREAM/DSTREAM nodes -> delta-computed on every refresh
	sinks         []*sinkConfig
	stateSinks    []stateSink
	kvSources     []kvSourceConfig
	hasSchedule   bool // true when at least one refreshChain/sink/stateSink item has a schedule
}

// deltaNode represents an ISTREAM or DSTREAM step: an append-only output table
// that accumulates row-level deltas relative to a shadow snapshot of the
// predecessor relation. On each refresh, rows added (ISTREAM) or removed
// (DSTREAM) since the last snapshot are inserted into the output table, and
// the shadow is updated to reflect the current state of the predecessor.
type deltaNode struct {
	name       string // output table name (same as the MV name would have been)
	shadowName string // shadow table name storing the previous predecessor snapshot
	predName   string // predecessor relation name
	predCols   []string
	strategy   analyticsservicepb.MapToDataStrategy
	sched      itemSchedule
	lastRun    time.Time
	triggered  bool
}

type sinkConfig struct {
	viewName   string
	kafkaTopic string
	kvStore    string
	// cursor tracks the last _id published to Kafka so that each refresh only
	// forwards rows that are new since the previous publish cycle. hasIDCol is
	// probed once (nil = not yet checked) and cached for subsequent refreshes.
	cursor    int64
	hasIDCol  *bool
	writer    *kafka.Writer // non-nil for Kafka sinks; created once at pipeline start
	kvClient  *redis.Client // non-nil for KV sinks; created once at pipeline start
	sched     itemSchedule
	lastRun   time.Time
	triggered bool // true when this sink belongs to the trigger-chain refresh path
}

type stateSink struct {
	sourceView string
	tableName  string
	keyCol     string
	valueCol   string
	operation  analyticsservicepb.StateOperation
	sched      itemSchedule
	lastRun    time.Time
	triggered  bool // true when this stateSink belongs to the trigger-chain refresh path
}


func New() (*AnalyticsServiceServer, error) {
	pool, err := connectDB(context.Background())
	if err != nil {
		return nil, fmt.Errorf("analyticsservice: failed to connect to DB: %w", err)
	}

	kafkaAddr := os.Getenv("KAFKA_ADDRESS")
	if kafkaAddr == "" {
		kafkaAddr = "172.17.0.1:9092"
	}

	serverCtx, serverCancel := context.WithCancel(context.Background())

	return &AnalyticsServiceServer{
		db:           pool,
		kafkaBrokers: []string{kafkaAddr},
		serverCtx:    serverCtx,
		serverCancel: serverCancel,
		pipelines:    make(map[string]*runningPipeline),
	}, nil
}

//  gRPC handlers 

func (s *AnalyticsServiceServer) Execute(
	ctx context.Context,
	req *analyticsservicepb.ExecuteRequest,
) (*analyticsservicepb.ExecuteResponse, error) {
	subgraph := req.GetSubgraph()
	hints := req.GetHints()

	log.Printf("[Analytics] Execute: subgraph=%s resources=%d steps=%d edges=%d",
		subgraph.GetName(), len(subgraph.GetResourceNodes()), len(subgraph.GetStepNodes()), len(subgraph.GetEdges()))

	jobID := fmt.Sprintf("%s-%d", subgraph.GetName(), time.Now().UnixMilli())

	if err := s.startPipeline(subgraph, hints, jobID); err != nil {
		return &analyticsservicepb.ExecuteResponse{Error: err.Error()}, nil
	}

	log.Printf("[Analytics] pipeline started, job_id=%s", jobID)
	return &analyticsservicepb.ExecuteResponse{
		JobId:      jobID,
		EngineUsed: analyticsservicepb.EnginePreference_MATERIALIZED_VIEW,
	}, nil
}

func (s *AnalyticsServiceServer) Plan(
	ctx context.Context,
	req *analyticsservicepb.ExecuteRequest,
) (*analyticsservicepb.PlanResponse, error) {
	subgraph := req.GetSubgraph()
	steps, err := buildPhysicalPlan(subgraph)
	if err != nil {
		return &analyticsservicepb.PlanResponse{Error: err.Error()}, nil
	}
	return &analyticsservicepb.PlanResponse{
		SelectedEngine: analyticsservicepb.EnginePreference_MATERIALIZED_VIEW,
		Reason:         "MATERIALIZED_VIEW engine selected: PostgreSQL materialized views with scheduled refresh",
		PhysicalPlan:   steps,
	}, nil
}

//  Database connection 

func connectDB(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("ANALYTICS_DB_DSN")
	if dsn == "" {
		dsn = "postgres://nitric:password@172.17.0.1:5432/analytics_db"
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping analytics DB: %w", err)
	}
	return pool, nil
}
