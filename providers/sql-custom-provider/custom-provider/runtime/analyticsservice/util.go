package analyticsservice

import (
	"strings"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)

// ─── Graph helpers ────────────────────────────────────────────────────────────

func buildInEdgeIndex(edges []*analyticsservicepb.Edge) map[string][]*analyticsservicepb.Edge {
	idx := make(map[string][]*analyticsservicepb.Edge)
	for _, e := range edges {
		idx[e.GetToNode()] = append(idx[e.GetToNode()], e)
	}
	return idx
}

func buildOutEdgeIndex(edges []*analyticsservicepb.Edge) map[string][]*analyticsservicepb.Edge {
	idx := make(map[string][]*analyticsservicepb.Edge)
	for _, e := range edges {
		idx[e.GetFromNode()] = append(idx[e.GetFromNode()], e)
	}
	return idx
}

func predecessorRelations(nodeID string, inEdges map[string][]*analyticsservicepb.Edge, nodeToRelation map[string]string) []string {
	edges := inEdges[nodeID]
	rels := make([]string, 0, len(edges))
	for _, e := range edges {
		if rel, ok := nodeToRelation[e.GetFromNode()]; ok {
			rels = append(rels, rel)
		}
	}
	return rels
}

// ─── Name helpers ─────────────────────────────────────────────────────────────

func mvRelationName(subgraphName, nodeID string) string {
	return "mv_" + sanitizeName(subgraphName) + "_" + sanitizeName(nodeID)
}

func sanitizeName(s string) string {
	r := strings.NewReplacer("-", "_", ".", "_", ":", "_", "/", "_", " ", "_")
	return strings.ToLower(strings.Trim(r.Replace(s), "_"))
}
