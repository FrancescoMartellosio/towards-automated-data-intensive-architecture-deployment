"""
router/subgraph_builder.py
--------------------------
Assembles one Subgraph proto per engine partition.

For each partition the builder:
  1. Collects the Step nodes assigned to that engine.
  2. Translates upstream producers into ResourceNode sources.
  3. Translates downstream consumers into ResourceNode sinks.
  4. Copies local (intra-partition) step-to-step edges verbatim.
  5. Injects HandoffSink nodes for outgoing cross-partition edges.
  6. Injects HandoffSource nodes for incoming cross-partition edges.

The result is self-contained: every node id referenced in a SubgraphEdge
is declared as either a ResourceNode or a Step inside the same Subgraph.

Handoff transport (KV store vs Kafka) is determined by the output mode of
the source step, computed by propagating PipelineMode forward from producers:
  - map_to_state  : always STATE  (DATA → STATE transition)
  - map_to_data   : always DATA   (STATE → DATA transition)
  - join          : DATA if any input is DATA; STATE only if all inputs are STATE
  - all others    : inherit the mode of their (single) input

Fan-out handling: when a step fans out to 2+ engines, the handoff strategy
depends on whether all outgoing cross-partition edges share the same schedule:
  - Same schedule (including all continuous/empty): one shared handoff channel.
    The source partition writes once; each destination partition gets its own
    source node pointing at the same resource_name, letting the code generator
    derive independent consumer identities from the unique node id.
  - Different schedules: one dedicated handoff channel per edge (default).
"""

from __future__ import annotations
import sys
import os
from collections import defaultdict

_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_root, '..', 'proto', 'generated'))
sys.path.insert(0, os.path.join(_root, '..', '..', 'dataflow_project', 'proto', 'generated'))

import adl_pb2        as adl_pb
import assignment_pb2 as asgn
import subgraph_pb2   as sg

from router.partitioner import Partition


#  handoff channel naming 

# Per-edge handoff (single cross-edge, or fan-out with different schedules)
def _channel_name(from_node: str, to_node: str) -> str:
    return f"handoff_{from_node}_to_{to_node}"

def _sink_id(from_node: str, to_node: str) -> str:
    return _channel_name(from_node, to_node) + "__sink"

def _source_id(from_node: str, to_node: str) -> str:
    return _channel_name(from_node, to_node) + "__source"


# Shared handoff (fan-out to 2+ engines with the same schedule)
def _shared_channel_name(from_node: str) -> str:
    return f"handoff_{from_node}"

def _shared_sink_id(from_node: str) -> str:
    return _shared_channel_name(from_node) + "__sink"

def _shared_source_id(from_node: str) -> str:
    return _shared_channel_name(from_node) + "__source"


#  resource node translation 

def _resource_type_for_producer(storage: int, mode: int) -> int:
    """DATA producers → Kafka source; STATE producers → KV store source."""
    if mode == adl_pb.STATE:
        return sg.KV_STORE_SOURCE
    return sg.KAFKA_SOURCE


def _resource_type_for_consumer(storage: int, mode: int) -> int:
    if mode == adl_pb.STATE:
        return sg.KV_STORE_SINK
    return sg.KAFKA_SINK


def _make_producer_resource(node_id: str, producer, sa) -> sg.ResourceNode:
    rn = sg.ResourceNode()
    rn.id            = node_id
    rn.resource_type = _resource_type_for_producer(sa.storage, producer.mode)
    rn.resource_name = sa.resource_name
    for fd in producer.schema:
        new_fd = rn.schema.add()
        new_fd.CopyFrom(fd)
    return rn


def _make_consumer_resource(node_id: str, consumer, sa) -> sg.ResourceNode:
    rn = sg.ResourceNode()
    rn.id            = node_id
    rn.resource_type = _resource_type_for_consumer(sa.storage, consumer.mode)
    rn.resource_name = sa.resource_name
    for fd in consumer.schema:
        new_fd = rn.schema.add()
        new_fd.CopyFrom(fd)
    return rn


def _compute_step_modes(adl, steps: dict) -> dict[str, int]:
    """
    Return {step_id: PipelineMode} for every step by propagating mode forward
    from producers through the graph (nodes are assumed to be topologically ordered by parser).

    Transition rules:
    -map_to_state → always STATE
    -map_to_data  → always DATA
    -join         → DATA if any input is DATA, STATE only if both inputs are STATE
    -others       → inherit mode of their input
    """
    incoming: dict[str, list[str]] = defaultdict(list)
    for edge in adl.edges:
        incoming[edge.to_node].append(edge.from_node)

    mode_of: dict[str, int] = {}

    for node in adl.nodes:
        #producer already have their mode assigned.
        if node.HasField('producer'):
            mode_of[node.id] = node.producer.mode
        #propagate mode through steps according to the rules above.
        elif node.HasField('step'):
            op = node.step.WhichOneof('operation')
            if op == 'map_to_state':
                mode_of[node.id] = adl_pb.STATE
            elif op == 'map_to_data':
                mode_of[node.id] = adl_pb.DATA
            else:
                #retrieve the mode of all input steps if present
                pred_modes = [mode_of[p] for p in incoming[node.id] if p in mode_of]
                if op == 'join':
                    # DATA if any input is DATA, STATE only if both inputs are STATE
                    mode_of[node.id] = (
                        adl_pb.STATE
                        if pred_modes and all(m == adl_pb.STATE for m in pred_modes)
                        else adl_pb.DATA
                    )
                else:
                    mode_of[node.id] = pred_modes[0] if pred_modes else adl_pb.DATA

    return {node_id: m for node_id, m in mode_of.items() if node_id in steps}


def _make_handoff_sink(from_node: str, to_node: str, state: bool) -> sg.ResourceNode:
    rn = sg.ResourceNode()
    rn.id            = _sink_id(from_node, to_node)
    rn.resource_type = sg.HANDOFF_KV_SINK if state else sg.HANDOFF_KAFKA_SINK
    rn.resource_name = _channel_name(from_node, to_node)
    return rn


def _make_handoff_source(from_node: str, to_node: str, state: bool) -> sg.ResourceNode:
    rn = sg.ResourceNode()
    rn.id            = _source_id(from_node, to_node)
    rn.resource_type = sg.HANDOFF_KV_SOURCE if state else sg.HANDOFF_KAFKA_SOURCE
    rn.resource_name = _channel_name(from_node, to_node)
    return rn


def _make_shared_handoff_sink(from_node: str, state: bool) -> sg.ResourceNode:
    rn = sg.ResourceNode()
    rn.id            = _shared_sink_id(from_node)
    rn.resource_type = sg.HANDOFF_KV_SINK if state else sg.HANDOFF_KAFKA_SINK
    rn.resource_name = _shared_channel_name(from_node)
    return rn


def _make_shared_handoff_source(from_node: str, state: bool) -> sg.ResourceNode:
    rn = sg.ResourceNode()
    rn.id            = _shared_source_id(from_node)
    rn.resource_type = sg.HANDOFF_KV_SOURCE if state else sg.HANDOFF_KAFKA_SOURCE
    rn.resource_name = _shared_channel_name(from_node)
    return rn


#  schedule parsing 

def _parse_schedule(s: str) -> sg.Schedule:
    """Parse a raw ADL schedule string into a Schedule proto message.
    Five-part strings are treated as cron; everything else as an interval."""
    if not s:
        return sg.Schedule()
    parts = s.strip().split()
    sched = sg.Schedule()
    if len(parts) == 5:
        sched.cron = s.strip()
    else:
        sched.interval = s.strip()
    return sched


#  edge helper 

def _edge(from_node: str, to_node: str, schedule: str = '') -> sg.SubgraphEdge:
    e = sg.SubgraphEdge()
    e.from_node = from_node
    e.to_node   = to_node
    if schedule:
        e.schedule.CopyFrom(_parse_schedule(schedule))
    return e


def build_subgraphs(assignment, part: Partition) -> sg.DataflowSubgraphs:
    """
    Build a DataflowSubgraphs proto from the DataflowAssignment and Partition.
    """
    adl = assignment.dataflow

    # index ADL nodes
    producers = {}
    consumers = {}
    steps     = {}
    for node in adl.nodes:
        if node.HasField('producer'):
            producers[node.id] = node.producer
        elif node.HasField('consumer'):
            consumers[node.id] = node.consumer
        elif node.HasField('step'):
            steps[node.id] = node.step

    storage_map = {sa.node_id: sa for sa in assignment.storage_assignments}
    step_output_mode = _compute_step_modes(adl, steps)

    # Determine which fan-out sources use a shared handoff channel.
    # A source uses shared handoff when it has 2+ outgoing cross-partition edges
    # that all carry the same schedule (including all empty/continuous).
    outgoing_cross: dict[str, list] = defaultdict(list)
    for edge in part.cross_edges:
        outgoing_cross[edge.from_node].append(edge)

    shared_fanout: dict[str, str] = {}  # from_node -> common schedule
    for from_node, edges in outgoing_cross.items():
        if len(edges) >= 2 and len({e.schedule for e in edges}) == 1:
            shared_fanout[from_node] = edges[0].schedule

    # Build incoming-edge index for the whole ADL graph (needed for right_source_mode).
    adl_incoming: dict[str, list[str]] = defaultdict(list)
    for edge in adl.edges:
        adl_incoming[edge.to_node].append(edge.from_node)

    # Unified mode lookup: covers both producers and steps.
    node_mode: dict[str, int] = {}
    for pid, producer in producers.items():
        node_mode[pid] = producer.mode
    for sid, m in step_output_mode.items():
        node_mode[sid] = m

    result = sg.DataflowSubgraphs()
    result.dataflow_name = adl.name

    for engine, step_ids in part.engine_to_steps.items():
        subgraph = result.subgraphs.add()
        subgraph.engine = engine
        subgraph.name   = adl.name

        seen_producers = set()
        seen_consumers = set()

        #1 step nodes (enrich Join with right_source_mode)
        for sid in step_ids:
            s = subgraph.step_nodes.add()
            s.CopyFrom(steps[sid])
            if s.HasField('join'):
                preds = adl_incoming.get(sid, [])
                if len(preds) >= 2:
                    s.join.right_source_mode = node_mode.get(preds[1], adl_pb.DATA)

        #2 producer sources + their edges into this partition ──────────
        for edge in part.producer_edges:
            if edge.to_node not in step_ids:
                continue
            pid = edge.from_node
            if pid not in seen_producers:
                seen_producers.add(pid)
                subgraph.resource_nodes.append(
                    _make_producer_resource(pid, producers[pid], storage_map[pid])
                )
            subgraph.edges.append(_edge(pid, edge.to_node, edge.schedule))

        #3 consumer sinks + their edges from this partition
        for edge in part.consumer_edges:
            if edge.from_node not in step_ids:
                continue
            cid = edge.to_node
            if cid not in seen_consumers:
                seen_consumers.add(cid)
                subgraph.resource_nodes.append(
                    _make_consumer_resource(cid, consumers[cid], storage_map[cid])
                )
            subgraph.edges.append(_edge(edge.from_node, cid, edge.schedule))

        #4 local step-to-step edges
        for edge in part.local_edges.get(engine, []):
            subgraph.edges.append(_edge(edge.from_node, edge.to_node, edge.schedule))

        #5 handoff sinks  (outgoing cross-partition edges)
        seen_shared_sinks: set[str] = set()
        for edge in part.cross_edges:
            if edge.from_node not in step_ids:
                continue
            from_node = edge.from_node
            state = step_output_mode[from_node] == adl_pb.STATE

            if from_node in shared_fanout:
                # Fan-out with uniform schedule: one shared sink, created only once.
                if from_node not in seen_shared_sinks:
                    seen_shared_sinks.add(from_node)
                    subgraph.resource_nodes.append(_make_shared_handoff_sink(from_node, state))
                    subgraph.edges.append(
                        _edge(from_node, _shared_sink_id(from_node), shared_fanout[from_node])
                    )
            else:
                subgraph.resource_nodes.append(_make_handoff_sink(from_node, edge.to_node, state))
                subgraph.edges.append(
                    _edge(from_node, _sink_id(from_node, edge.to_node), edge.schedule)
                )

        #6. handoff sources  (incoming cross-partition edges)
        seen_shared_sources: set[str] = set()
        for edge in part.cross_edges:
            if edge.to_node not in step_ids:
                continue
            from_node = edge.from_node
            state = step_output_mode[from_node] == adl_pb.STATE

            if from_node in shared_fanout:
                # Shared channel: one source node per destination partition,
                # all with the same resource_name. The node id is unique per
                # subgraph; the code generator derives consumer identity from it.
                if from_node not in seen_shared_sources:
                    seen_shared_sources.add(from_node)
                    subgraph.resource_nodes.append(_make_shared_handoff_source(from_node, state))
                subgraph.edges.append(
                    _edge(_shared_source_id(from_node), edge.to_node, shared_fanout[from_node])
                )
            else:
                subgraph.resource_nodes.append(_make_handoff_source(from_node, edge.to_node, state))
                subgraph.edges.append(
                    _edge(_source_id(from_node, edge.to_node), edge.to_node, edge.schedule)
                )

    return result
