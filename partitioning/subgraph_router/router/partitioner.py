"""
router/partitioner.py
---------------------
Groups nodes by engine and classifies every ADL edge into one of four buckets:

  producer_edges   — producer → step
  consumer_edges   — step → consumer
  local_edges      — step(E) → step(E)  (same engine)
  cross_edges      — step(E1) → step(E2)  (different engines)

Returns a Partition dataclass consumed by the subgraph builder.
"""

from __future__ import annotations
from collections import defaultdict
from dataclasses import dataclass, field


@dataclass
class Partition:
    # set of step node_ids assigned to each engine
    engine_to_steps:  dict[int, set[str]]

    # edges where from_node is a producer
    producer_edges:   list

    # edges where to_node is a consumer
    consumer_edges:   list

    # edges where both endpoints are steps on the same engine
    # maps engine -> list of internal edges for that engine
    local_edges:      dict[int, list]

    # edges that cross engine boundaries (step(E1) -> step(E2))
    cross_edges:      list


def partition(adl, engine_assignments) -> Partition:
    """
    Partition an ADL Dataflow proto given a separate EngineAssignments proto.

    adl               — dataflow.adl.v1.Dataflow
    engine_assignments — assignment.v1.EngineAssignments

    Returns a Partition grouping steps by engine and classifying every edge.
    """
    engine_map: dict[str, int] = {
        ea.node_id: ea.engine for ea in engine_assignments.engine_assignments
    }

    producer_ids: set[str] = set()
    consumer_ids: set[str] = set()

    #identify the producer and consumer nodes, which are not assigned to any engine
    for node in adl.nodes:
        if node.HasField('producer'):
            producer_ids.add(node.id)
        elif node.HasField('consumer'):
            consumer_ids.add(node.id)

    # group steps by engine
    engine_to_steps: dict[int, set[str]] = defaultdict(set)
    for node_id, engine in engine_map.items():
        engine_to_steps[engine].add(node_id)

    producer_edges: list = []
    consumer_edges: list = []
    local_edges: dict[int, list] = defaultdict(list)
    cross_edges: list = []

    for edge in adl.edges:
        from_node, to_node = edge.from_node, edge.to_node
        #nodes from producer and to consumer are not cross-edges by default
        #because producers and consumers do not have engine assignments
        if from_node in producer_ids:
            producer_edges.append(edge)
        elif to_node in consumer_ids:
            consumer_edges.append(edge)
        else:
            from_engine = engine_map[from_node]
            to_engine = engine_map[to_node]
            if from_engine == to_engine:
                local_edges[from_engine].append(edge)
            else:
                cross_edges.append(edge)

    return Partition(
        engine_to_steps=dict(engine_to_steps),
        producer_edges=producer_edges,
        consumer_edges=consumer_edges,
        local_edges=dict(local_edges),
        cross_edges=cross_edges,
    )
