"""
graph_checker.py
----------------
Structural checks on the edge graph (phase 3, before schema propagation).
All checks here operate on the declared topology only — node kinds and edge
connectivity — without access to inferred schemas or modes.

Checks:
 1. Every node referenced in an edge must be declared.
 2. Every action component must have at least one incoming edge.
 3. Only join nodes may have more than one incoming edge.
 4. Every action component must have at least one outgoing edge.
 5. Every producer must have at least one outgoing edge.
 6. Every consumer must have at least one incoming edge.
 7. Producers must have no incoming edges (they are sources).
 8. Consumers must have no outgoing edges (they are sinks).
 9. Join nodes must have exactly two incoming edges.
10. The graph must be acyclic (no cycles).
11. Every non-producer node must be reachable from at least one producer.
12. Every non-consumer node must have a path to at least one consumer.

Mode and schedule checks are in schema_propagator.py (phase 4), because
they depend on the inferred pipeline mode of each node, which is only
available after schema propagation.
"""

from __future__ import annotations
from collections import defaultdict, deque
from dsl.semantic.symbol_table import SymbolTable, NodeKind


def check_graph(table: SymbolTable) -> list[str]:
    """run all structural graph checks"""
    errors = []
    errors.extend(_check_edge_references(table))
    errors.extend(_check_degree(table))
    errors.extend(_check_producer_consumer_edges(table))
    errors.extend(_check_join_inputs(table))
    errors.extend(_check_cycles(table))
    if not any("cycle" in e for e in errors):
        errors.extend(_check_reachability(table))
    return errors


def topological_order(table: SymbolTable) -> list[str]:
    """
    Return all node names in topological order (sources first, sinks last).
    """
    outgoing  = defaultdict(list)
    in_degree = defaultdict(int)
    all_nodes = set(table.nodes.keys())

    for from_node, to_node, _ in table.edges:
        if from_node in all_nodes and to_node in all_nodes:
            outgoing[from_node].append(to_node)
            in_degree[to_node] += 1

    queue  = deque(n for n in all_nodes if in_degree[n] == 0)
    result = []

    while queue:
        node = queue.popleft()
        result.append(node)
        for downstream in outgoing[node]:
            in_degree[downstream] -= 1
            if in_degree[downstream] == 0:
                queue.append(downstream)

    return result



def _check_edge_references(table: SymbolTable) -> list[str]:
    """Every node name in an edge must be declared."""
    errors = []
    for from_node, to_node, _ in table.edges:
        if table.get(from_node) is None:
            errors.append(f"  edge references undeclared node '{from_node}'")
        if table.get(to_node) is None:
            errors.append(f"  edge references undeclared node '{to_node}'")
    return errors


def _check_degree(table: SymbolTable) -> list[str]:
    """
    Check that every node has the right number of incoming and outgoing edges.
    """
    incoming = defaultdict(list)
    outgoing = defaultdict(list)
    # incoming holds all  nodes that have an edge pointing to a given node
    # outgoing holds all nodes that a given node points to
    for from_node, to_node, _ in table.edges:
        outgoing[from_node].append(to_node)
        incoming[to_node].append(from_node)

    errors = []

    #check that producers have at least an outgoing edge, otherwise they are
    #useless
    for node in table.producers():
        if not outgoing[node.name]:
            errors.append(
                f"  producer '{node.name}' has no outgoing edges — "
                f"its data is never used"
            )
    #check that consumers have at least an incoming edge
    for node in table.consumers():
        if not incoming[node.name]:
            errors.append(
                f"  consumer '{node.name}' has no incoming edges — "
                f"it will never receive any data"
            )
    #action components must have at least one incoming and one outgoing edge
    for node in table.action_components():
        if not incoming[node.name]:
            errors.append(
                f"  '{node.name}' has no incoming edges — "
                f"it has no data source and can never execute"
            )
        if node.kind != NodeKind.JOIN and len(incoming[node.name]) > 1:
            errors.append(
                f"  '{node.name}' has {len(incoming[node.name])} incoming edges — "
                f"only join nodes can merge multiple flows"
            )
        if not outgoing[node.name]:
            errors.append(
                f"  '{node.name}' has no outgoing edges — "
                f"its output is never used (missing edge to consumer?)"
            )

    return errors


def _check_producer_consumer_edges(table: SymbolTable) -> list[str]:
    """producers must not receive data, consumers must not send data"""
    incoming = defaultdict(list)
    outgoing = defaultdict(list)
    for from_node, to_node, _ in table.edges:
        outgoing[from_node].append(to_node)
        incoming[to_node].append(from_node)

    errors = []
    for node in table.producers():
        if incoming[node.name]:
            errors.append(
                f"  producer '{node.name}' has incoming edges — "
                f"producers are sources and cannot receive data"
            )
    for node in table.consumers():
        if outgoing[node.name]:
            errors.append(
                f"  consumer '{node.name}' has outgoing edges — "
                f"consumers are sinks and cannot send data"
            )
    return errors


def _check_join_inputs(table: SymbolTable) -> list[str]:
    """
    Join nodes must have exactly two incoming edges.
    to merge multiple flows, you can concatenate multiple join nodes
    """
    incoming = defaultdict(list)
    for from_node, to_node, _ in table.edges:
        incoming[to_node].append(from_node)

    errors = []
    for node in table.action_components():
        if node.kind == NodeKind.JOIN:
            n = len(incoming[node.name])
            if n != 2:
                errors.append(
                    f"  join '{node.name}' has {n} incoming edge(s) "
                    f"but requires exactly 2"
                )
    return errors


def _check_cycles(table: SymbolTable) -> list[str]:
    """detect cycles"""
    outgoing  = defaultdict(list)
    in_degree = defaultdict(int)
    all_nodes = set(table.nodes.keys())

    for from_node, to_node, _ in table.edges:
        if from_node in all_nodes and to_node in all_nodes:
            outgoing[from_node].append(to_node)
            in_degree[to_node] += 1

    queue   = deque(n for n in all_nodes if in_degree[n] == 0)
    visited = 0

    while queue:
        node = queue.popleft()
        visited += 1
        for downstream in outgoing[node]:
            in_degree[downstream] -= 1
            if in_degree[downstream] == 0:
                queue.append(downstream)

    if visited < len(all_nodes):
        cycle_nodes = sorted(n for n in all_nodes if in_degree[n] > 0)
        return [f"  cycle detected involving nodes: {', '.join(cycle_nodes)}"]
    return []


def _check_reachability(table: SymbolTable) -> list[str]:
    """
    two reachability checks:

    Forward pass (from producers to consumers):
    Every node that is not a producer must be reachable from at least one of the producers

    Backward pass (from consumers):
    Every node that is not a consumer must have a path to at least one of the consumers
    (otherwise it's a dead end that produces data never consumed)
    """
    outgoing = defaultdict(set)
    incoming = defaultdict(set)
    for from_node, to_node, _ in table.edges:
        outgoing[from_node].add(to_node)
        incoming[to_node].add(from_node)

    all_nodes     = set(table.nodes.keys())
    producer_names = {n.name for n in table.producers()}
    consumer_names = {n.name for n in table.consumers()}

    #forward BFS from all producers
    reachable_from_producer = set(producer_names)
    queue = deque(producer_names)
    while queue:
        node = queue.popleft()
        for downstream in outgoing[node]:
            if downstream not in reachable_from_producer:
                reachable_from_producer.add(downstream)
                queue.append(downstream)

    #forward BFS from all consumers (backwards in the graph)
    can_reach_consumer = set(consumer_names)
    queue = deque(consumer_names)
    while queue:
        node = queue.popleft()
        for upstream in incoming[node]:
            if upstream not in can_reach_consumer:
                can_reach_consumer.add(upstream)
                queue.append(upstream)

    errors = []

    for name in all_nodes:
        node = table.get(name)
        if node is None:
            continue

        # skip producers for forward check, consumers for backward check
        if node.kind != NodeKind.PRODUCER and name not in reachable_from_producer:
            errors.append(
                f"  '{name}' is not reachable from any producer — "
                f"it has no data source (missing edge from upstream node?)"
            )

        if node.kind != NodeKind.CONSUMER and name not in can_reach_consumer:
            errors.append(
                f"  '{name}' has no path to any consumer — "
                f"its output is never consumed (missing edge to downstream node?)"
            )

    return errors