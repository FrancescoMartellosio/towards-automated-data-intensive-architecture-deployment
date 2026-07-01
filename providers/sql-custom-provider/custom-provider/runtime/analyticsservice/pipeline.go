package analyticsservice

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	kafka "github.com/segmentio/kafka-go"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

func (s *AnalyticsServiceServer) startPipeline(
	subgraph *analyticsservicepb.Subgraph,
	hints *analyticsservicepb.Hints,
	jobID string,
) error {
	s.mu.Lock()
	for id, p := range s.pipelines {
		if hasPrefix(id, subgraph.GetName()+"-") {
			p.cancel()
			delete(s.pipelines, id)
		}
	}
	s.mu.Unlock()

	inEdges := buildInEdgeIndex(subgraph.GetEdges())
	outEdges := buildOutEdgeIndex(subgraph.GetEdges())

	nodeToRelation := map[string]string{}
	tsColByRelation := map[string]string{} // relation → timestamp column for FIRST/LAST ordering
	// schemaByRelation stores the declared user fields per relation name so that
	// ensureJoinMV can enumerate right-side columns without duplicating the
	// internal _id / _inserted_at / _topic columns from the left side.
	schemaByRelation := map[string][]*analyticsservicepb.FieldDef{}

	// applySched returns the itemSchedule for a node. If Hints.refresh_schedule
	// is set it overrides all per-edge schedules with a uniform interval.
	var hintInterval time.Duration
	if hints != nil && hints.GetRefreshSchedule() != "" {
		hintInterval = parseIntervalString(hints.GetRefreshSchedule())
	}
	applySched := func(nodeID string) itemSchedule {
		if hintInterval > 0 {
			return itemSchedule{interval: hintInterval}
		}
		return inEdgeSchedule(nodeID, inEdges)
	}

	//  compute trigger-reachable nodes via BFS 
	// A node is trigger-reachable when it can be reached from a Kafka source
	// exclusively via edges that carry no schedule. Such nodes are refreshed
	// by the pg_notify listener instead of the timer loop.
	// When a global hint interval is active, all nodes are scheduled and the
	// trigger path is never used.
	unschedAdj := map[string][]string{} // node → successors via unscheduled edges
	triggerReachable := map[string]bool{}
	if hintInterval == 0 {
		for _, e := range subgraph.GetEdges() {
			sched := e.GetSchedule()
			if sched == nil || (sched.GetInterval() == "" && sched.GetCron() == "") {
				unschedAdj[e.GetFromNode()] = append(unschedAdj[e.GetFromNode()], e.GetToNode())
			}
		}
		var bfsQueue []string
		for _, rn := range subgraph.GetResourceNodes() {
			switch rn.GetResourceType() {
			case analyticsservicepb.ResourceType_KAFKA_SOURCE,
				analyticsservicepb.ResourceType_HANDOFF_KAFKA_SOURCE:
				bfsQueue = append(bfsQueue, rn.GetId())
			}
		}
		for len(bfsQueue) > 0 {
			cur := bfsQueue[0]
			bfsQueue = bfsQueue[1:]
			for _, succ := range unschedAdj[cur] {
				if !triggerReachable[succ] {
					triggerReachable[succ] = true
					bfsQueue = append(bfsQueue, succ)
				}
			}
		}
	}

	var refreshChain []scheduledMV
	var triggerChain []string
	var triggerTables []string
	var deltaChain []deltaNode
	var sinks []*sinkConfig
	var stateSinks []stateSink
	var kvSources []kvSourceConfig

	for _, rn := range subgraph.GetResourceNodes() {
		switch rn.GetResourceType() {

		case analyticsservicepb.ResourceType_KAFKA_SOURCE,
			analyticsservicepb.ResourceType_HANDOFF_KAFKA_SOURCE:
			schema := rn.GetSchema()
			tableName := "raw_" + sanitizeName(rn.GetResourceName())
			if err := s.createStreamTable(tableName, schema); err != nil {
				return fmt.Errorf("resource %s: %w", rn.GetId(), err)
			}
			nodeToRelation[rn.GetId()] = tableName
			schemaByRelation[tableName] = schema
			tsColByRelation[tableName] = "_inserted_at"
			// If this source has any direct unscheduled successors, install an
			// AFTER INSERT trigger so those successors are woken on new data.
			if len(unschedAdj[rn.GetId()]) > 0 {
				triggerTables = append(triggerTables, tableName)
			}

		case analyticsservicepb.ResourceType_KV_STORE_SOURCE,
			analyticsservicepb.ResourceType_HANDOFF_KV_SOURCE:
			tableName := "state_" + sanitizeName(rn.GetResourceName())
			if err := s.ensureStateTable(tableName); err != nil {
				return fmt.Errorf("resource %s: %w", rn.GetId(), err)
			}
			nodeToRelation[rn.GetId()] = tableName
			tsColByRelation[tableName] = "updated_at"
			kvSched := edgesSchedule(outEdges[rn.GetId()])
			if hintInterval > 0 {
				kvSched = itemSchedule{interval: hintInterval}
			}
			kvSources = append(kvSources, kvSourceConfig{
				storeName: rn.GetResourceName(),
				tableName: tableName,
				schema:    rn.GetSchema(),
				client:    redis.NewClient(&redis.Options{Addr: rn.GetResourceName() + "-redis:6379"}),
				sched:     kvSched,
			})
		}
	}

	for _, step := range subgraph.GetStepNodes() {
		preds := predecessorRelations(step.GetId(), inEdges, nodeToRelation)
		predRelation := ""
		if len(preds) > 0 {
			predRelation = preds[0]
		}
		mvName := mvRelationName(subgraph.GetName(), step.GetId())

		if ms := step.GetMapToState(); ms != nil {
			ss := stateSink{
				sourceView: predRelation,
				tableName:  "state_" + sanitizeName(subgraph.GetName()+"_"+step.GetId()),
				keyCol:     ms.GetKeyColumn(),
				valueCol:   ms.GetValueColumn(),
				operation:  ms.GetOperation(),
				sched:      applySched(step.GetId()),
				triggered:  triggerReachable[step.GetId()],
			}
			if err := s.ensureStateTable(ss.tableName); err != nil {
				return err
			}
			stateSinks = append(stateSinks, ss)
			nodeToRelation[step.GetId()] = ss.tableName
			tsColByRelation[ss.tableName] = "updated_at"
		} else if step.GetJoin() != nil {
			if len(preds) < 2 {
				return fmt.Errorf("join step %s: expected 2 inputs, got %d", step.GetId(), len(preds))
			}
			rightSchema := schemaByRelation[preds[1]]
			if err := s.ensureJoinMV(mvName, preds[0], preds[1], step.GetJoin(), rightSchema); err != nil {
				return fmt.Errorf("join step %s: %w", step.GetId(), err)
			}
			if triggerReachable[step.GetId()] {
				triggerChain = append(triggerChain, mvName)
			} else {
				refreshChain = append(refreshChain, scheduledMV{name: mvName, sched: applySched(step.GetId())})
			}
			nodeToRelation[step.GetId()] = mvName
			tsColByRelation[mvName] = tsColByRelation[preds[0]]
		} else if mtd := step.GetMapToData(); mtd != nil &&
			(mtd.GetStrategy() == analyticsservicepb.MapToDataStrategy_ISTREAM ||
				mtd.GetStrategy() == analyticsservicepb.MapToDataStrategy_DSTREAM) {
			shadowName := "shadow_" + mvName
			predCols, err := s.ensureDeltaTable(mvName, shadowName, predRelation)
			if err != nil {
				return fmt.Errorf("step %s: %w", step.GetId(), err)
			}
			dn := deltaNode{
				name:       mvName,
				shadowName: shadowName,
				predName:   predRelation,
				predCols:   predCols,
				strategy:   mtd.GetStrategy(),
				sched:      applySched(step.GetId()),
				triggered:  triggerReachable[step.GetId()],
			}
			deltaChain = append(deltaChain, dn)
			nodeToRelation[step.GetId()] = mvName
			tsColByRelation[mvName] = "_inserted_at"
		} else {
			if err := s.ensureStepMV(mvName, predRelation, step, tsColByRelation[predRelation]); err != nil {
				return fmt.Errorf("step %s: %w", step.GetId(), err)
			}
			if triggerReachable[step.GetId()] {
				triggerChain = append(triggerChain, mvName)
			} else {
				refreshChain = append(refreshChain, scheduledMV{name: mvName, sched: applySched(step.GetId())})
			}
			nodeToRelation[step.GetId()] = mvName
			tsColByRelation[mvName] = tsColByRelation[predRelation]
		}
	}

	for _, rn := range subgraph.GetResourceNodes() {
		switch rn.GetResourceType() {

		case analyticsservicepb.ResourceType_KAFKA_SINK,
			analyticsservicepb.ResourceType_HANDOFF_KAFKA_SINK:
			predRelation := ""
			if preds := predecessorRelations(rn.GetId(), inEdges, nodeToRelation); len(preds) > 0 {
				predRelation = preds[0]
			}
			sinks = append(sinks, &sinkConfig{
				viewName:   predRelation,
				kafkaTopic: rn.GetResourceName(),
				writer: kafka.NewWriter(kafka.WriterConfig{
					Brokers:  s.kafkaBrokers,
					Topic:    rn.GetResourceName(),
					Balancer: &kafka.LeastBytes{},
				}),
				sched:     applySched(rn.GetId()),
				triggered: triggerReachable[rn.GetId()],
			})

		case analyticsservicepb.ResourceType_KV_STORE_SINK,
			analyticsservicepb.ResourceType_HANDOFF_KV_SINK:
			predRelation := ""
			if preds := predecessorRelations(rn.GetId(), inEdges, nodeToRelation); len(preds) > 0 {
				predRelation = preds[0]
			}
			sinks = append(sinks, &sinkConfig{
				viewName:  predRelation,
				kvStore:   rn.GetResourceName(),
				kvClient:  redis.NewClient(&redis.Options{Addr: rn.GetResourceName() + "-redis:6379"}),
				sched:     applySched(rn.GetId()),
				triggered: triggerReachable[rn.GetId()],
			})
		}
	}

	// Initialise Kafka sink cursors now — after all MVs are created but before
	// any events arrive. 

	for _, sink := range sinks {
		if sink.kafkaTopic == "" {
			continue
		}
		safe := pgx.Identifier{sink.viewName}.Sanitize()
		_, err := s.db.Exec(s.serverCtx, fmt.Sprintf(`SELECT "_id" FROM %s LIMIT 0`, safe))
		if err != nil {
			f := false
			sink.hasIDCol = &f
			continue
		}
		t := true
		sink.hasIDCol = &t
		var maxID int64
		_ = s.db.QueryRow(s.serverCtx, fmt.Sprintf(`SELECT COALESCE(MAX("_id"), 0) FROM %s`, safe)).Scan(&maxID)
		sink.cursor = maxID
		log.Printf("[Analytics] sink %s: cursor initialised to %d", sink.viewName, maxID)
	}

	// hasSchedule is true when at least one non-triggered item carries a
	// schedule. When false (all items are trigger-based) the timer loop is
	// skipped entirely.
	hasSchedule := len(refreshChain) > 0
	if !hasSchedule {
		for _, dn := range deltaChain {
			if !dn.triggered {
				hasSchedule = true
				break
			}
		}
	}
	if !hasSchedule {
		for _, ss := range stateSinks {
			if !ss.triggered {
				hasSchedule = true
				break
			}
		}
	}
	if !hasSchedule {
		for _, sink := range sinks {
			if !sink.triggered {
				hasSchedule = true
				break
			}
		}
	}

	pipeCtx, pipeCancel := context.WithCancel(s.serverCtx)
	pipe := &runningPipeline{
		cancel:        pipeCancel,
		refreshChain:  refreshChain,
		triggerChain:  triggerChain,
		triggerTables: triggerTables,
		deltaChain:    deltaChain,
		sinks:         sinks,
		stateSinks:    stateSinks,
		kvSources:     kvSources,
		hasSchedule:   hasSchedule,
	}

	// Spawn goroutines for Kafka source resource nodes. KV sources are polled
	// synchronously at the start of each refresh cycle instead (see refresh.go).
	for _, rn := range subgraph.GetResourceNodes() {
		tableName := nodeToRelation[rn.GetId()]
		switch rn.GetResourceType() {
		case analyticsservicepb.ResourceType_KAFKA_SOURCE,
			analyticsservicepb.ResourceType_HANDOFF_KAFKA_SOURCE:
			go s.consumeKafka(pipeCtx, rn.GetResourceName(), tableName, rn.GetSchema())
		}
	}

	go s.runRefreshLoop(pipeCtx, pipe, jobID)

	// Close persistent sink/source connections when the pipeline is cancelled.
	go func() {
		<-pipeCtx.Done()
		for _, sink := range pipe.sinks {
			if sink.writer != nil {
				_ = sink.writer.Close()
			}
			if sink.kvClient != nil {
				_ = sink.kvClient.Close()
			}
		}
		for _, kv := range pipe.kvSources {
			_ = kv.client.Close()
		}
	}()

	s.mu.Lock()
	s.pipelines[jobID] = pipe
	s.mu.Unlock()

	return nil
}

// hasPrefix is a helper to avoid importing "strings" just for this.
func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
