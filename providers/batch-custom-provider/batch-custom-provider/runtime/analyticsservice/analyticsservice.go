package analyticsservice

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	cron "github.com/robfig/cron/v3"
	"github.com/segmentio/kafka-go"
	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ─── Offset strategy ──────────────────────────────────────────────────────────

type offsetStrategy int

const (
	strategyIncremental offsetStrategy = iota // safe to use consumer-group offset tracking
	strategyFullHistory                        // must re-read earliest → latest every run
)

type partitionOffsets map[int]int64   // partition ID → offset
type topicOffsets map[string]partitionOffsets // topic → per-partition offsets

// analyzeOffsetStrategy inspects the subgraph and returns the required read
// strategy for every Kafka (DATA-mode) source topic.
func analyzeOffsetStrategy(subgraph *analyticsservicepb.Subgraph) map[string]offsetStrategy {
	nodes := make(map[string]*analyticsservicepb.Node)
	for _, n := range subgraph.GetNodes() {
		nodes[n.GetId()] = n
	}

	successors := make(map[string][]string)
	predecessors := make(map[string][]string)
	for _, e := range subgraph.GetEdges() {
		successors[e.GetFromNode()] = append(successors[e.GetFromNode()], e.GetToNode())
		predecessors[e.GetToNode()] = append(predecessors[e.GetToNode()], e.GetFromNode())
	}

	result := make(map[string]offsetStrategy)

	for _, n := range subgraph.GetNodes() {
		// Collect the Kafka topic for regular DATA sources and for handoff SOURCE nodes
		// with Kafka transport — both require offset strategy analysis.
		var topic string
		if src := n.GetSource(); src != nil && src.GetStream() != nil {
			topic = src.GetStream().GetTopic()
		} else if h := n.GetHandoff(); h != nil &&
			h.GetDirection() == analyticsservicepb.HandoffDirection_SOURCE &&
			h.GetKafka() != nil {
			topic = h.GetKafka().GetTopic()
		} else {
			continue
		}
		strategy := strategyIncremental

		visited := make(map[string]bool)
		queue := []string{n.GetId()}

	outer:
		for len(queue) > 0 {
			curr := queue[0]
			queue = queue[1:]
			if visited[curr] {
				continue
			}
			visited[curr] = true

			currNode := nodes[curr]
			if currNode == nil {
				continue
			}

			if step := currNode.GetStep(); step != nil {
				if stepRequiresFullHistory(curr, step, predecessors, nodes) {
					strategy = strategyFullHistory
					break outer
				}
			}

			queue = append(queue, successors[curr]...)
		}

		result[topic] = strategy
	}

	return result
}

// stepRequiresFullHistory returns true when the step cannot produce a correct
// result unless the source is read from offset 0 every time.
func stepRequiresFullHistory(
	nodeID string,
	step *analyticsservicepb.Step,
	predecessors map[string][]string,
	nodes map[string]*analyticsservicepb.Node,
) bool {
	// Non-idempotent MapToState operations accumulate over the full history.
	if m := step.GetMapToState(); m != nil {
		switch m.GetOperation() {
		case analyticsservicepb.StateOperation_INCREMENT,
			analyticsservicepb.StateOperation_DECREMENT,
			analyticsservicepb.StateOperation_MAXIMUM,
			analyticsservicepb.StateOperation_MINIMUM,
			analyticsservicepb.StateOperation_COLLECT:
			return true
		}
	}

	// An Aggregate that is NOT immediately preceded by a Window is unbounded
	// and therefore needs the full topic history to be correct.
	if step.GetAggregate() != nil {
		for _, predID := range predecessors[nodeID] {
			if pred := nodes[predID]; pred != nil {
				if pred.GetStep() != nil && pred.GetStep().GetWindow() != nil {
					return false // bounded by a tumbling/sliding window — incremental is OK
				}
			}
		}
		return true // no Window predecessor → unbounded aggregate
	}

	return false
}

// ─── Kafka offset helpers ─────────────────────────────────────────────────────

// fetchSnapshotBoundaries returns:
//   - startOffsets: consumer-group committed offsets (0 for uninitialised partitions)
//   - endOffsets:   current log-end offsets, used as the snapshot boundary to
//     commit after a successful job so the next run starts from here.
func fetchSnapshotBoundaries(
	ctx context.Context,
	brokerAddr string,
	groupID string,
	topics []string,
) (topicOffsets, topicOffsets, error) {
	// Resolve partition IDs for every topic.
	topicPartitions := make(map[string][]int)
	for _, topic := range topics {
		parts, err := kafka.LookupPartitions(ctx, "tcp", brokerAddr, topic)
		if err != nil {
			return nil, nil, fmt.Errorf("lookup partitions for %s: %w", topic, err)
		}
		ids := make([]int, len(parts))
		for i, p := range parts {
			ids[i] = p.ID
		}
		topicPartitions[topic] = ids
	}

	client := &kafka.Client{Addr: kafka.TCP(brokerAddr)}

	// Consumer-group committed offsets → startingOffsets.
	fetchResp, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: groupID,
		Topics:  topicPartitions,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("offset fetch: %w", err)
	}

	startOffsets := make(topicOffsets)
	for topic, parts := range fetchResp.Topics {
		po := make(partitionOffsets)
		for _, p := range parts {
			if p.CommittedOffset >= 0 {
				po[p.Partition] = p.CommittedOffset
			} else {
				po[p.Partition] = 0 // uninitialised → start from beginning
			}
		}
		startOffsets[topic] = po
	}

	// Log-end offsets → snapshot boundary / endingOffsets.
	listReq := &kafka.ListOffsetsRequest{
		Topics: make(map[string][]kafka.OffsetRequest),
	}
	for topic, ids := range topicPartitions {
		reqs := make([]kafka.OffsetRequest, len(ids))
		for i, id := range ids {
			reqs[i] = kafka.LastOffsetOf(id)
		}
		listReq.Topics[topic] = reqs
	}

	listResp, err := client.ListOffsets(ctx, listReq)
	if err != nil {
		return nil, nil, fmt.Errorf("list offsets: %w", err)
	}

	endOffsets := make(topicOffsets)
	for topic, parts := range listResp.Topics {
		po := make(partitionOffsets)
		for _, p := range parts {
			po[p.Partition] = p.LastOffset
		}
		endOffsets[topic] = po
	}

	return startOffsets, endOffsets, nil
}

// commitOffsets commits endOffsets to the consumer group after a successful job.
func commitOffsets(ctx context.Context, brokerAddr string, groupID string, offsets topicOffsets) error {
	client := &kafka.Client{Addr: kafka.TCP(brokerAddr)}

	topics := make(map[string][]kafka.OffsetCommit)
	for topic, po := range offsets {
		commits := make([]kafka.OffsetCommit, 0, len(po))
		for partition, offset := range po {
			commits = append(commits, kafka.OffsetCommit{
				Partition: partition,
				Offset:    offset,
			})
		}
		topics[topic] = commits
	}

	_, err := client.OffsetCommit(ctx, &kafka.OffsetCommitRequest{
		GroupID: groupID,
		Topics:  topics,
	})
	return err
}

// buildOffsetJSON builds the Spark-native startingOffsets / endingOffsets JSON
// for a single topic: {"topicName":{"0":50,"1":60}}
func buildOffsetJSON(topic string, po partitionOffsets) string {
	inner := make(map[string]int64, len(po))
	for partition, offset := range po {
		inner[strconv.Itoa(partition)] = offset
	}
	b, _ := json.Marshal(inner)
	return fmt.Sprintf(`{%q:%s}`, topic, string(b))
}


type AnalyticsServiceServer struct {
	analyticsservicepb.UnimplementedAnalyticsServiceServer
	sparkBatchAddr string
	kafkaAddr      string

	serverCtx    context.Context
	serverCancel context.CancelFunc

	mu        sync.Mutex
	pipelines map[string]context.CancelFunc
}

type batchSchedule struct {
	interval  time.Duration
	cronSched cron.Schedule
}

func (bs batchSchedule) hasSchedule() bool {
	return bs.interval > 0 || bs.cronSched != nil
}

func (bs batchSchedule) nextFireAfter(t time.Time) time.Time {
	if bs.cronSched != nil {
		return bs.cronSched.Next(t)
	}
	if bs.interval > 0 {
		return t.Add(bs.interval)
	}
	return t
}


func New() (*AnalyticsServiceServer, error) {
	sparkAddr := os.Getenv("SPARK_BATCH_ADDR")
	if sparkAddr == "" {
		sparkAddr = "spark-submit-job:50052"
	}
	kafkaAddr := os.Getenv("KAFKA_ADDRESS")
	if kafkaAddr == "" {
		kafkaAddr = "kafka-broker:9092"
	}
	serverCtx, serverCancel := context.WithCancel(context.Background())
	return &AnalyticsServiceServer{
		sparkBatchAddr: sparkAddr,
		kafkaAddr:      kafkaAddr,
		serverCtx:      serverCtx,
		serverCancel:   serverCancel,
		pipelines:      make(map[string]context.CancelFunc),
	}, nil
}


func (s *AnalyticsServiceServer) Execute(
	ctx context.Context,
	req *analyticsservicepb.ExecuteRequest,
) (*analyticsservicepb.ExecuteResponse, error) {
	subgraph := req.GetSubgraph()
	hints := req.GetHints()

	jobID := fmt.Sprintf("%s-%d", subgraph.GetName(), time.Now().UnixMilli())
	log.Printf("[Analytics Batch] %s: starting async, spark=%s", jobID, s.sparkBatchAddr)

	sched := extractSchedule(subgraph.GetEdges(), hints)

	pipeCtx, pipeCancel := context.WithCancel(s.serverCtx)

	s.mu.Lock()
	if old, exists := s.pipelines[jobID]; exists {
		old()
	}
	s.pipelines[jobID] = pipeCancel
	s.mu.Unlock()

	go func() {
		// Run the first job immediately in the background.
		if err := s.runOnce(subgraph, hints); err != nil {
			log.Printf("[Analytics Batch] %s: first run error: %v", jobID, err)
		}

		// If a schedule is declared, continue with the schedule loop.
		// The loop fires on wall-clock aligned slots rather than completion time,
		// so interval schedules do not drift.
		if sched.hasSchedule() {
			log.Printf("[Analytics Batch] %s: schedule loop started", jobID)
			s.runScheduleLoop(pipeCtx, subgraph, hints, jobID, sched)
		}

		s.mu.Lock()
		delete(s.pipelines, jobID)
		s.mu.Unlock()
		pipeCancel()
	}()

	return &analyticsservicepb.ExecuteResponse{
		JobId:      jobID,
		EngineUsed: analyticsservicepb.EnginePreference_SPARK_BATCH,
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

	sched := extractSchedule(subgraph.GetEdges(), req.GetHints())
	reason := "SPARK_BATCH engine selected: bounded Spark job, run-once"
	if sched.interval > 0 {
		reason = fmt.Sprintf("SPARK_BATCH engine selected: bounded Spark job, repeated every %s", sched.interval)
	} else if sched.cronSched != nil {
		reason = "SPARK_BATCH engine selected: bounded Spark job, repeated on cron schedule"
	}

	return &analyticsservicepb.PlanResponse{
		SelectedEngine: analyticsservicepb.EnginePreference_SPARK_BATCH,
		Reason:         reason,
		PhysicalPlan:   steps,
	}, nil
}

// ─── Schedule loop ────────────────────────────────────────────────────────────

func (s *AnalyticsServiceServer) runScheduleLoop(
	ctx context.Context,
	subgraph *analyticsservicepb.Subgraph,
	hints *analyticsservicepb.Hints,
	jobID string,
	sched batchSchedule,
) {
	// Anchor to the next wall-clock slot from now (the first run already happened).
	nextFire := sched.nextFireAfter(time.Now())
	for {
		delay := time.Until(nextFire)
		if delay < 0 {
			delay = 0
		}
		select {
		case <-ctx.Done():
			log.Printf("[Analytics Batch] %s: schedule loop stopped", jobID)
			return
		case <-time.After(delay):
		}

		scheduledFire := nextFire
		if err := s.runOnce(subgraph, hints); err != nil {
			log.Printf("[Analytics Batch] %s: tick error: %v", jobID, err)
		}

		// Advance from the scheduled fire time, not completion time, to prevent drift.
		nextFire = sched.nextFireAfter(scheduledFire)

		// Skip any slots that were missed because the job took longer than the interval.
		for time.Now().After(nextFire) {
			log.Printf("[Analytics Batch] %s: skipping missed slot at %v", jobID, nextFire)
			nextFire = sched.nextFireAfter(nextFire)
		}
	}
}

// ─── Spark batch execution ────────────────────────────────────────────────────

func (s *AnalyticsServiceServer) runOnce(
	subgraph *analyticsservicepb.Subgraph,
	hints *analyticsservicepb.Hints,
) error {
	// Determine the read strategy for each Kafka source in the subgraph.
	strategies := analyzeOffsetStrategy(subgraph)

	var incrementalTopics []string
	for topic, strategy := range strategies {
		if strategy == strategyIncremental {
			incrementalTopics = append(incrementalTopics, topic)
		}
	}

	groupID := fmt.Sprintf("nitric-batch-%s", subgraph.GetName())
	perTopicStart := make(map[string]string)
	perTopicEnd := make(map[string]string)
	var snapshotEnd topicOffsets // committed to consumer group after success

	// Fetch snapshot boundaries for incremental topics.
	if len(incrementalTopics) > 0 {
		startOff, endOff, err := fetchSnapshotBoundaries(
			s.serverCtx, s.kafkaAddr, groupID, incrementalTopics)
		if err != nil {
			// Non-fatal: fall back to earliest so the job still runs.
			log.Printf("[Analytics Batch] offset fetch failed (%v), falling back to earliest for incremental topics", err)
			for _, topic := range incrementalTopics {
				perTopicStart[topic] = "earliest"
			}
		} else {
			snapshotEnd = endOff
			for topic, po := range startOff {
				perTopicStart[topic] = buildOffsetJSON(topic, po)
			}
			for topic, po := range endOff {
				perTopicEnd[topic] = buildOffsetJSON(topic, po)
			}
		}
	}

	// Full-history topics always read from the beginning; no end pinning needed.
	for topic, strategy := range strategies {
		if strategy == strategyFullHistory {
			perTopicStart[topic] = "earliest"
		}
	}

	dialCtx, cancel := context.WithTimeout(s.serverCtx, 15*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(dialCtx, s.sparkBatchAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to spark batch at %s: %w", s.sparkBatchAddr, err)
	}
	defer conn.Close()

	batchHints := &analyticsservicepb.BatchHints{
		PartitionColumn:         hints.GetPartitionColumn(),
		AdaptiveQuery:           hints.GetAdaptiveQuery(),
		ShufflePartitions:       hints.GetShufflePartitions(),
		PerTopicStartingOffsets: perTopicStart,
		PerTopicEndingOffsets:   perTopicEnd,
	}

	execCtx, execCancel := context.WithTimeout(s.serverCtx, 10*time.Minute)
	defer execCancel()

	client := analyticsservicepb.NewSparkBatchExecutionServiceClient(conn)
	resp, err := client.Execute(execCtx, &analyticsservicepb.SparkBatchExecuteRequest{
		Subgraph: subgraph,
		Hints:    batchHints,
	})
	if err != nil {
		return fmt.Errorf("spark batch execution failed: %w", err)
	}
	if resp.GetError() != "" {
		return fmt.Errorf("spark batch error: %s", resp.GetError())
	}

	// Commit the snapshot boundaries for incremental topics only after success.
	// If the job failed we do not commit, so the next run re-reads the same window.
	if snapshotEnd != nil {
		if err := commitOffsets(s.serverCtx, s.kafkaAddr, groupID, snapshotEnd); err != nil {
			log.Printf("[Analytics Batch] offset commit failed: %v (next run will re-process some events)", err)
		}
	}

	log.Printf("[Analytics Batch] run complete — rows_written=%d output=%s",
		resp.GetRowsWritten(), resp.GetOutputPath())
	return nil
}


func buildPhysicalPlan(subgraph *analyticsservicepb.Subgraph) ([]*analyticsservicepb.StepTranslation, error) {
	inEdges := make(map[string][]*analyticsservicepb.Edge)
	for _, e := range subgraph.GetEdges() {
		inEdges[e.GetToNode()] = append(inEdges[e.GetToNode()], e)
	}
	nodeOutputs := map[string]string{}

	var steps []*analyticsservicepb.StepTranslation

	for i, node := range subgraph.GetNodes() {
		switch k := node.GetKind().(type) {
		case *analyticsservicepb.Node_Source:
			var origin string
			if ss := k.Source.GetStream(); ss != nil {
				origin = "kafka:" + ss.GetTopic()
			} else if kv := k.Source.GetKv(); kv != nil {
				origin = "redis:" + kv.GetStore()
			}
			nodeOutputs[node.GetId()] = origin
			steps = append(steps, &analyticsservicepb.StepTranslation{
				StepIndex:           int32(i),
				Operation:           "Source",
				PhysicalTranslation: fmt.Sprintf("Bounded read from %s (%d typed fields)", origin, len(k.Source.GetSchema())),
				ModeAtStep:          k.Source.GetMode(),
			})

		case *analyticsservicepb.Node_Step:
			edges := inEdges[node.GetId()]
			pred := ""
			if len(edges) > 0 {
				pred = nodeOutputs[edges[0].GetFromNode()]
			}
			output := "df:" + sanitizeName(node.GetId())
			nodeOutputs[node.GetId()] = output

			physical := describeStep(k.Step, pred)
			steps = append(steps, &analyticsservicepb.StepTranslation{
				StepIndex:           int32(i),
				Operation:           stepOpName(k.Step),
				PhysicalTranslation: physical,
			})

		case *analyticsservicepb.Node_Sink:
			edges := inEdges[node.GetId()]
			pred := ""
			if len(edges) > 0 {
				pred = nodeOutputs[edges[0].GetFromNode()]
			}
			var dest string
			if ss := k.Sink.GetStream(); ss != nil {
				dest = "kafka:" + ss.GetTopic()
			} else if kv := k.Sink.GetKv(); kv != nil {
				dest = "redis:" + kv.GetStore()
			}
			steps = append(steps, &analyticsservicepb.StepTranslation{
				StepIndex:           int32(i),
				Operation:           "Sink",
				PhysicalTranslation: fmt.Sprintf("Write %s → %s (overwrite)", pred, dest),
			})

		case *analyticsservicepb.Node_Handoff:
			steps = append(steps, &analyticsservicepb.StepTranslation{
				StepIndex:           int32(i),
				Operation:           "Handoff",
				PhysicalTranslation: "cross-engine boundary (skipped by batch engine)",
			})
		}
	}
	return steps, nil
}

func describeStep(step *analyticsservicepb.Step, input string) string {
	switch op := step.GetOperation().(type) {
	case *analyticsservicepb.Step_Filter:
		return fmt.Sprintf("df.filter(<predicate>) on %s", input)
	case *analyticsservicepb.Step_Select:
		return fmt.Sprintf("df.select(%s) on %s", strings.Join(op.Select.GetColumns(), ", "), input)
	case *analyticsservicepb.Step_Derive:
		names := make([]string, len(op.Derive.GetExpressions()))
		for i, e := range op.Derive.GetExpressions() {
			names[i] = e.GetOutputColumn()
		}
		return fmt.Sprintf("df.withColumn(%s) on %s", strings.Join(names, ", "), input)
	case *analyticsservicepb.Step_Aggregate:
		return fmt.Sprintf("df.groupBy(%s).agg(...) on %s",
			strings.Join(op.Aggregate.GetGroupBy(), ", "), input)
	case *analyticsservicepb.Step_Window:
		w := op.Window
		if w.GetSlide() != "" {
			return fmt.Sprintf("df.withColumn(window(%s, duration=%s, slide=%s)) on %s",
				w.GetTimeColumn(), w.GetDuration(), w.GetSlide(), input)
		}
		return fmt.Sprintf("df.withColumn(window(%s, duration=%s)) on %s",
			w.GetTimeColumn(), w.GetDuration(), input)
	case *analyticsservicepb.Step_Join:
		j := op.Join
		return fmt.Sprintf("df.join(right, %s = %s, %s) on %s",
			j.GetLeftKey(), j.GetRightKey(), j.GetJoinType(), input)
	case *analyticsservicepb.Step_MapToState:
		ms := op.MapToState
		return fmt.Sprintf("df.groupBy(%s).agg(%s → %s) → STATE",
			ms.GetKeyColumn(), ms.GetOperation(), ms.GetValueColumn())
	case *analyticsservicepb.Step_MapToData:
		return fmt.Sprintf("STATE → DATA (strategy=%s) on %s", op.MapToData.GetStrategy(), input)
	}
	return fmt.Sprintf("unknown step on %s", input)
}

func stepOpName(step *analyticsservicepb.Step) string {
	switch step.GetOperation().(type) {
	case *analyticsservicepb.Step_Filter:
		return "Filter"
	case *analyticsservicepb.Step_Select:
		return "Select"
	case *analyticsservicepb.Step_Derive:
		return "Derive"
	case *analyticsservicepb.Step_Aggregate:
		return "Aggregate"
	case *analyticsservicepb.Step_Window:
		return "Window"
	case *analyticsservicepb.Step_MapToState:
		return "MapToState"
	case *analyticsservicepb.Step_MapToData:
		return "MapToData"
	case *analyticsservicepb.Step_Join:
		return "Join"
	}
	return "Step"
}


func extractSchedule(edges []*analyticsservicepb.Edge, hints *analyticsservicepb.Hints) batchSchedule {
	if hints != nil && hints.GetRefreshSchedule() != "" {
		rs := hints.GetRefreshSchedule()
		if d := parseIntervalString(rs); d > 0 {
			return batchSchedule{interval: d}
		}
		if s, err := cron.ParseStandard(rs); err == nil {
			return batchSchedule{cronSched: s}
		}
		log.Printf("[Analytics Batch] refresh_schedule %q is neither a valid interval nor a cron expression (ignored)", rs)
	}

	var bestInterval time.Duration
	var bestCron cron.Schedule
	for _, e := range edges {
		if e.GetSchedule() == nil {
			continue
		}
		if iv := e.GetSchedule().GetInterval(); iv != "" {
			if d := parseIntervalString(iv); d > 0 && (bestInterval == 0 || d < bestInterval) {
				bestInterval = d
				bestCron = nil
			}
		}
		if c := e.GetSchedule().GetCron(); c != "" && bestInterval == 0 && bestCron == nil {
			s, err := cron.ParseStandard(c)
			if err != nil {
				log.Printf("[Analytics Batch] invalid cron expression %q: %v (ignored)", c, err)
				continue
			}
			bestCron = s
		}
	}

	if bestInterval > 0 {
		return batchSchedule{interval: bestInterval}
	}
	if bestCron != nil {
		return batchSchedule{cronSched: bestCron}
	}
	return batchSchedule{}
}

func parseIntervalString(s string) time.Duration {
	parts := strings.Fields(strings.ToLower(s))
	if len(parts) < 2 {
		return 0
	}
	n, err := strconv.Atoi(parts[0])
	if err != nil || n <= 0 {
		return 0
	}
	switch parts[1] {
	case "second", "seconds", "sec", "s":
		return time.Duration(n) * time.Second
	case "minute", "minutes", "min", "m":
		return time.Duration(n) * time.Minute
	case "hour", "hours", "h":
		return time.Duration(n) * time.Hour
	case "day", "days", "d":
		return time.Duration(n) * 24 * time.Hour
	}
	return 0
}


func sanitizeName(s string) string {
	r := strings.NewReplacer("-", "_", ".", "_", ":", "_", "/", "_", " ", "_")
	return strings.ToLower(strings.Trim(r.Replace(s), "_"))
}
