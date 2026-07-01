package analyticsservice

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

func buildPhysicalPlan(subgraph *analyticsservicepb.Subgraph) ([]*analyticsservicepb.StepTranslation, error) {
	inEdges := buildInEdgeIndex(subgraph.GetEdges())
	nodeToRelation := map[string]string{}
	schemaByRelation := map[string][]*analyticsservicepb.FieldDef{}
	var steps []*analyticsservicepb.StepTranslation

	idx := 0

	for _, rn := range subgraph.GetResourceNodes() {
		if !isSourceType(rn.GetResourceType()) {
			continue
		}
		var (
			op        string
			tableName string
			physical  string
		)
		switch rn.GetResourceType() {
		case analyticsservicepb.ResourceType_KAFKA_SOURCE,
			analyticsservicepb.ResourceType_HANDOFF_KAFKA_SOURCE:
			tableName = "raw_" + sanitizeName(rn.GetResourceName())
			op = "Source"
			physical = fmt.Sprintf(
				"CREATE TABLE IF NOT EXISTS %s (%d typed columns)",
				tableName, len(rn.GetSchema()),
			)
		case analyticsservicepb.ResourceType_KV_STORE_SOURCE,
			analyticsservicepb.ResourceType_HANDOFF_KV_SOURCE:
			tableName = "state_" + sanitizeName(rn.GetResourceName())
			op = "Source"
			physical = fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (key TEXT PK, value JSONB)", tableName)
		}
		nodeToRelation[rn.GetId()] = tableName
		schemaByRelation[tableName] = rn.GetSchema()
		steps = append(steps, &analyticsservicepb.StepTranslation{
			StepIndex:           int32(idx),
			Operation:           op,
			PhysicalTranslation: physical,
		})
		idx++
	}

	for _, step := range subgraph.GetStepNodes() {
		preds := predecessorRelations(step.GetId(), inEdges, nodeToRelation)
		pred := ""
		if len(preds) > 0 {
			pred = preds[0]
		}
		mvName := mvRelationName(subgraph.GetName(), step.GetId())
		nodeToRelation[step.GetId()] = mvName

		var physical string
		if step.GetJoin() != nil && len(preds) >= 2 {
			j := step.GetJoin()
			if j.GetJoinType() == analyticsservicepb.JoinType_LEFT_SEMI {
				physical = fmt.Sprintf(
					"CREATE MATERIALIZED VIEW %s AS SELECT l.* FROM %s l WHERE EXISTS (SELECT 1 FROM %s r WHERE l.%s = r.%s)",
					mvName, preds[0], preds[1],
					pgx.Identifier{j.GetLeftKey()}.Sanitize(), pgx.Identifier{j.GetRightKey()}.Sanitize(),
				)
			} else {
				rightSchema := schemaByRelation[preds[1]]
				rightCols := make([]string, 0, len(rightSchema))
				for _, f := range rightSchema {
					rightCols = append(rightCols, pgx.Identifier{f.GetName()}.Sanitize())
				}
				selList := "l.*"
				if len(rightCols) > 0 {
					selList += ", " + strings.Join(rightCols, ", ")
				}
				physical = fmt.Sprintf(
					"CREATE MATERIALIZED VIEW %s AS SELECT %s FROM %s l %s JOIN %s r ON l.%s = r.%s",
					mvName, selList, preds[0], joinTypeToSQL(j.GetJoinType()), preds[1],
					pgx.Identifier{j.GetLeftKey()}.Sanitize(), pgx.Identifier{j.GetRightKey()}.Sanitize(),
				)
			}
		} else {
			q, err := buildStepQuery(pred, step, "", false)
			if err != nil {
				return nil, fmt.Errorf("step %s: %w", step.GetId(), err)
			}
			physical = fmt.Sprintf("CREATE MATERIALIZED VIEW %s AS %s", mvName, q)
		}
		steps = append(steps, &analyticsservicepb.StepTranslation{
			StepIndex:           int32(idx),
			Operation:           stepOpName(step),
			PhysicalTranslation: physical,
		})
		idx++
	}

	for _, rn := range subgraph.GetResourceNodes() {
		if isSourceType(rn.GetResourceType()) {
			continue
		}
		preds := predecessorRelations(rn.GetId(), inEdges, nodeToRelation)
		pred := ""
		if len(preds) > 0 {
			pred = preds[0]
		}
		var dest string
		switch rn.GetResourceType() {
		case analyticsservicepb.ResourceType_KAFKA_SINK:
			dest = "kafka:" + rn.GetResourceName()
		case analyticsservicepb.ResourceType_KV_STORE_SINK:
			dest = "kv:" + rn.GetResourceName()
		case analyticsservicepb.ResourceType_HANDOFF_KAFKA_SINK:
			dest = "handoff:kafka:" + rn.GetResourceName()
		case analyticsservicepb.ResourceType_HANDOFF_KV_SINK:
			dest = "handoff:kv:" + rn.GetResourceName()
		}
		steps = append(steps, &analyticsservicepb.StepTranslation{
			StepIndex:           int32(idx),
			Operation:           "Sink",
			PhysicalTranslation: fmt.Sprintf("SELECT row_to_json(t) FROM %s t → produce → %s", pred, dest),
		})
		idx++
	}

	return steps, nil
}

// isSourceType returns true for resource types that represent read endpoints.
func isSourceType(rt analyticsservicepb.ResourceType) bool {
	switch rt {
	case analyticsservicepb.ResourceType_KAFKA_SOURCE,
		analyticsservicepb.ResourceType_KV_STORE_SOURCE,
		analyticsservicepb.ResourceType_HANDOFF_KAFKA_SOURCE,
		analyticsservicepb.ResourceType_HANDOFF_KV_SOURCE:
		return true
	}
	return false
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
