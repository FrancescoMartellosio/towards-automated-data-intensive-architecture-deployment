package analyticsservice

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

// isDue reports whether an item with the given schedule and lastRun should fire
// at now. Items with no schedule always fire (trigger-chain path only).
func isDue(sched itemSchedule, lastRun, now time.Time) bool {
	if !sched.hasSchedule() {
		return true
	}
	return !now.Before(sched.nextFireAfter(lastRun))
}

// refresh loop

func (s *AnalyticsServiceServer) runRefreshLoop(
	ctx context.Context,
	pipe *runningPipeline,
	jobID string,
) {
	// Install INSERT triggers for any Kafka source tables that feed unscheduled
	// downstream nodes, regardless of whether the pipeline also has a schedule.
	if len(pipe.triggerTables) > 0 {
		if err := s.installInsertTrigger(ctx, pipe, jobID); err != nil {
			log.Printf("[Analytics] %s: failed to install insert trigger: %v", jobID, err)
		}
	}
	if !pipe.hasSchedule {
		return
	}

	log.Printf("[Analytics] %s: refresh loop started (schedule-based)", jobID)
	for {
		next := pipelineNextFireTime(pipe)
		delay := time.Until(next)
		if delay < 0 {
			delay = 0
		}
		select {
		case <-ctx.Done():
			log.Printf("[Analytics] %s: refresh loop stopped", jobID)
			return
		case <-time.After(delay):
			if err := s.refreshPipeline(ctx, pipe, jobID); err != nil {
				log.Printf("[Analytics] %s: refresh error: %v", jobID, err)
			}
		}
	}
}

// pipelineNextFireTime returns the earliest next-fire time across all scheduled
// (non-triggered) items in the pipeline.
func pipelineNextFireTime(pipe *runningPipeline) time.Time {
	var next time.Time
	consider := func(sched itemSchedule, lastRun time.Time) {
		if !sched.hasSchedule() {
			return
		}
		t := sched.nextFireAfter(lastRun)
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}
	for _, mv := range pipe.refreshChain {
		consider(mv.sched, mv.lastRun)
	}
	for _, dn := range pipe.deltaChain {
		if !dn.triggered {
			consider(dn.sched, dn.lastRun)
		}
	}
	for _, ss := range pipe.stateSinks {
		if !ss.triggered {
			consider(ss.sched, ss.lastRun)
		}
	}
	for _, sink := range pipe.sinks {
		if !sink.triggered {
			consider(sink.sched, sink.lastRun)
		}
	}
	if next.IsZero() {
		return time.Now()
	}
	return next
}

func (s *AnalyticsServiceServer) refreshPipeline(ctx context.Context, pipe *runningPipeline, jobID string) error {
	now := time.Now()

	// Poll each KV source whose schedule is due before touching any materialised
	// view, so that downstream views always read a current Redis snapshot.
	for i := range pipe.kvSources {
		kv := &pipe.kvSources[i]
		if isDue(kv.sched, kv.lastRun, now) {
			s.pollKVStore(ctx, *kv)
			kv.lastRun = now
		}
	}

	// Iterate in topological order so a predecessor that is also due on this
	// wake is refreshed before its successor reads from it.
	for i := range pipe.refreshChain {
		mv := &pipe.refreshChain[i]
		if isDue(mv.sched, mv.lastRun, now) {
			safe := pgx.Identifier{mv.name}.Sanitize()
			if _, err := s.db.Exec(ctx, fmt.Sprintf("REFRESH MATERIALIZED VIEW %s", safe)); err != nil {
				return fmt.Errorf("refresh %s: %w", mv.name, err)
			}
			mv.lastRun = now
		}
	}
	for i := range pipe.deltaChain {
		dn := &pipe.deltaChain[i]
		if dn.triggered {
			continue
		}
		if isDue(dn.sched, dn.lastRun, now) {
			if err := s.refreshDeltaNode(ctx, dn, jobID); err != nil {
				log.Printf("[Analytics] %s: delta node %s error: %v", jobID, dn.name, err)
			}
			dn.lastRun = now
		}
	}
	for i := range pipe.stateSinks {
		ss := &pipe.stateSinks[i]
		if ss.triggered {
			continue // handled by refreshTriggerChain on INSERT
		}
		if isDue(ss.sched, ss.lastRun, now) {
			if err := s.applyStateSink(ctx, *ss); err != nil {
				log.Printf("[Analytics] %s: state sink %s error: %v", jobID, ss.tableName, err)
			}
			ss.lastRun = now
		}
	}
	for _, sink := range pipe.sinks {
		if sink.triggered {
			continue // handled by refreshTriggerChain on INSERT
		}
		if isDue(sink.sched, sink.lastRun, now) {
			if sink.kafkaTopic != "" {
				if err := s.produceSinkToKafka(ctx, sink); err != nil {
					log.Printf("[Analytics] %s: kafka sink %s error: %v", jobID, sink.kafkaTopic, err)
				}
			}
			if sink.kvStore != "" {
				if err := s.produceKVSink(ctx, sink); err != nil {
					log.Printf("[Analytics] %s: kv sink %s error: %v", jobID, sink.kvStore, err)
				}
			}
			sink.lastRun = now
		}
	}
	return nil
}

// refreshDeltaNode computes the delta between the current predecessor state and
// the previous snapshot stored in the shadow table, appends the delta rows to
// the output table, then updates the shadow to match the current state.
func (s *AnalyticsServiceServer) refreshDeltaNode(ctx context.Context, dn *deltaNode, jobID string) error {
	safeName := pgx.Identifier{dn.name}.Sanitize()
	safeShadow := pgx.Identifier{dn.shadowName}.Sanitize()
	safePred := pgx.Identifier{dn.predName}.Sanitize()

	colList := ""
	if len(dn.predCols) > 0 {
		quoted := make([]string, len(dn.predCols))
		for i, c := range dn.predCols {
			quoted[i] = pgx.Identifier{c}.Sanitize()
		}
		colList = "(" + strings.Join(quoted, ", ") + ")"
	}

	var deltaSQL string
	switch dn.strategy {
	case analyticsservicepb.MapToDataStrategy_ISTREAM:
		deltaSQL = fmt.Sprintf(
			`INSERT INTO %s %s SELECT * FROM %s EXCEPT ALL SELECT * FROM %s`,
			safeName, colList, safePred, safeShadow,
		)
	case analyticsservicepb.MapToDataStrategy_DSTREAM:
		deltaSQL = fmt.Sprintf(
			`INSERT INTO %s %s SELECT * FROM %s EXCEPT ALL SELECT * FROM %s`,
			safeName, colList, safeShadow, safePred,
		)
	}

	if _, err := s.db.Exec(ctx, deltaSQL); err != nil {
		return fmt.Errorf("delta insert %s: %w", dn.name, err)
	}

	if _, err := s.db.Exec(ctx, fmt.Sprintf(`TRUNCATE %s`, safeShadow)); err != nil {
		return fmt.Errorf("truncate shadow %s: %w", dn.shadowName, err)
	}
	if _, err := s.db.Exec(ctx, fmt.Sprintf(`INSERT INTO %s SELECT * FROM %s`, safeShadow, safePred)); err != nil {
		return fmt.Errorf("update shadow %s: %w", dn.shadowName, err)
	}
	return nil
}


//trigger-based refresh
func (s *AnalyticsServiceServer) installInsertTrigger(ctx context.Context, pipe *runningPipeline, jobID string) error {
	if len(pipe.triggerTables) == 0 {
		return nil
	}

	safeJobID := sanitizeName(jobID)
	channel := "analytics_refresh_" + safeJobID

	funcSQL := fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION notify_%s() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_notify('%s', '%s');
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
	`, safeJobID, channel, jobID)
	if _, err := s.db.Exec(s.serverCtx, funcSQL); err != nil {
		return fmt.Errorf("create trigger function: %w", err)
	}

	for _, table := range pipe.triggerTables {
		safeTable := pgx.Identifier{table}.Sanitize()
		triggerName := "analytics_trg_" + safeJobID + "_" + sanitizeName(table)
		safeTriggerName := pgx.Identifier{triggerName}.Sanitize()
		if _, err := s.db.Exec(s.serverCtx, fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s", safeTriggerName, safeTable)); err != nil {
			return fmt.Errorf("drop trigger on %s: %w", table, err)
		}
		createTrigSQL := fmt.Sprintf(
			"CREATE TRIGGER %s AFTER INSERT ON %s FOR EACH STATEMENT EXECUTE FUNCTION notify_%s()",
			safeTriggerName, safeTable, safeJobID,
		)
		if _, err := s.db.Exec(s.serverCtx, createTrigSQL); err != nil {
			return fmt.Errorf("create trigger on %s: %w", table, err)
		}
		log.Printf("[Analytics] %s: installed trigger on %s", jobID, table)
	}

	go s.listenForRefresh(ctx, pipe, jobID, channel)
	return nil
}

func (s *AnalyticsServiceServer) listenForRefresh(ctx context.Context, pipe *runningPipeline, jobID, channel string) {
	dsn := os.Getenv("ANALYTICS_DB_DSN")
	if dsn == "" {
		dsn = "postgres://nitric:password@172.17.0.1:5432/analytics_db"
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		log.Printf("[Analytics] %s: LISTEN connect error: %v", jobID, err)
		return
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		log.Printf("[Analytics] %s: LISTEN error: %v", jobID, err)
		return
	}
	log.Printf("[Analytics] %s: trigger-based listener started on %s", jobID, channel)

	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[Analytics] %s: notification error: %v", jobID, err)
			return
		}
		if n.Payload == jobID {
			if err := s.refreshTriggerChain(ctx, pipe, jobID); err != nil {
				log.Printf("[Analytics] %s: trigger refresh error: %v", jobID, err)
			}
		}
	}
}

// refreshTriggerChain refreshes all trigger-chain MVs and triggered sinks in
// response to a pg_notify event from a Kafka source INSERT.
func (s *AnalyticsServiceServer) refreshTriggerChain(ctx context.Context, pipe *runningPipeline, jobID string) error {
	for _, mvName := range pipe.triggerChain {
		safe := pgx.Identifier{mvName}.Sanitize()
		if _, err := s.db.Exec(ctx, fmt.Sprintf("REFRESH MATERIALIZED VIEW %s", safe)); err != nil {
			return fmt.Errorf("trigger refresh %s: %w", mvName, err)
		}
	}
	for i := range pipe.deltaChain {
		dn := &pipe.deltaChain[i]
		if !dn.triggered {
			continue
		}
		if err := s.refreshDeltaNode(ctx, dn, jobID); err != nil {
			log.Printf("[Analytics] %s: trigger delta node %s error: %v", jobID, dn.name, err)
		}
	}
	for _, ss := range pipe.stateSinks {
		if !ss.triggered {
			continue
		}
		if err := s.applyStateSink(ctx, ss); err != nil {
			log.Printf("[Analytics] %s: trigger state sink %s error: %v", jobID, ss.tableName, err)
		}
	}
	for _, sink := range pipe.sinks {
		if !sink.triggered {
			continue
		}
		if sink.kafkaTopic != "" {
			if err := s.produceSinkToKafka(ctx, sink); err != nil {
				log.Printf("[Analytics] %s: trigger kafka sink %s error: %v", jobID, sink.kafkaTopic, err)
			}
		}
		if sink.kvStore != "" {
			if err := s.produceKVSink(ctx, sink); err != nil {
				log.Printf("[Analytics] %s: trigger kv sink %s error: %v", jobID, sink.kvStore, err)
			}
		}
	}
	return nil
}
