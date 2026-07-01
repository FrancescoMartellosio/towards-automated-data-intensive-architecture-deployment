"""
router/printer.py
-----------------
Pretty-prints a DataflowSubgraphs proto to stdout.
"""

from __future__ import annotations
import sys
import os

_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_root, '..', 'proto', 'generated'))
sys.path.insert(0, os.path.join(_root, '..', '..', 'dataflow_project', 'proto', 'generated'))

import assignment_pb2 as asgn
import subgraph_pb2   as sg
import adl_pb2        as adl


_ENGINE_NAME = {
    asgn.SPARK_STREAMING: 'SPARK_STREAMING',
    asgn.SPARK_BATCH:     'SPARK_BATCH',
    asgn.POSTGRESQL_MV:   'POSTGRESQL_MV',
}

_STORAGE_NAME = {
    asgn.KAFKA:           'KAFKA',
    asgn.KEY_VALUE_STORE: 'KEY_VALUE_STORE',
}

_RESOURCE_LABEL = {
    sg.KAFKA_SOURCE:         'kafka_source',
    sg.KAFKA_SINK:           'kafka_sink',
    sg.KV_STORE_SOURCE:      'kv_source',
    sg.KV_STORE_SINK:        'kv_sink',
    sg.HANDOFF_KAFKA_SOURCE: 'handoff_kafka_source',
    sg.HANDOFF_KAFKA_SINK:   'handoff_kafka_sink',
    sg.HANDOFF_KV_SOURCE:    'handoff_kv_source',
    sg.HANDOFF_KV_SINK:      'handoff_kv_sink',
}

_FIELD_TYPE_NAME = {
    adl.DOUBLE:    'DOUBLE',
    adl.LONG:      'LONG',
    adl.STRING:    'STRING',
    adl.BOOLEAN:   'BOOLEAN',
    adl.TIMESTAMP: 'TIMESTAMP',
}

_OP_KIND = {
    'filter':       'filter',
    'derive':       'derive',
    'select':       'select',
    'window':       'window',
    'aggregate':    'aggregate',
    'join':         'join',
    'map_to_state': 'map_to_state',
    'map_to_data':  'map_to_data',
}


def _schedule_str(schedule) -> str:
    which = schedule.WhichOneof('trigger')
    if which == 'cron':
        return schedule.cron
    if which == 'interval':
        return schedule.interval
    return ''


def _schema_str(fields) -> str:
    if not fields:
        return ''
    parts = [f"{f.name}:{_FIELD_TYPE_NAME.get(f.type, '?')}" for f in fields]
    return '{' + ', '.join(parts) + '}'


def _step_summary(step: adl.Step) -> str:
    kind = step.WhichOneof('operation')
    if kind == 'filter':
        return 'filter'
    if kind == 'derive':
        cols = ', '.join(e.output_column for e in step.derive.expressions)
        return f'derive  [{cols}]'
    if kind == 'select':
        cols = ', '.join(step.select.columns) or '*'
        return f'select  [{cols}]'
    if kind == 'window':
        w = step.window
        slide = f'  SLIDE {w.slide}' if w.slide else ''
        return f'window  duration={w.duration}  time_col={w.time_column}{slide}'
    if kind == 'aggregate':
        agg = step.aggregate
        grp  = ', '.join(agg.group_by)
        cols = ', '.join(f'{adl.AggFunc.Name(a.function)}({a.output_name})' for a in agg.aggs)
        return f'aggregate  GROUP BY [{grp}]  aggs=[{cols}]'
    if kind == 'join':
        j = step.join
        jtype = adl.JoinType.Name(j.join_type)
        return f'join  ON {j.left_key}={j.right_key}  TYPE {jtype}'
    if kind == 'map_to_state':
        m = step.map_to_state
        op = adl.StateOperation.Name(m.operation)
        return f'map_to_state  KEY {m.key_column}  VALUE {m.value_column}  USING {op}'
    if kind == 'map_to_data':
        op = adl.StreamOperator.Name(step.map_to_data.operator)
        return f'map_to_data  {op}'
    return kind or '?'


def print_assignments(assignments: asgn.Assignments) -> None:
    print(f'Assignments {{')
    print(f'  dataflow_name: "{assignments.engine.dataflow_name}"')
    print()

    for ea in assignments.engine.engine_assignments:
        engine = _ENGINE_NAME.get(ea.engine, str(ea.engine))
        print(f'  engine_assignment {{')
        print(f'    node_id: "{ea.node_id}"')
        print(f'    engine:  {engine}')
        print(f'  }}')

    print()

    for sa in assignments.storage:
        storage = _STORAGE_NAME.get(sa.storage, str(sa.storage))
        print(f'  storage_assignment {{')
        print(f'    node_id:       "{sa.node_id}"')
        print(f'    storage:       {storage}')
        print(f'    resource_name: "{sa.resource_name}"')
        print(f'  }}')

    print('}')
    print()


def print_subgraphs(result: sg.DataflowSubgraphs) -> None:
    print(f"DataflowSubgraphs: {result.dataflow_name}")
    print(f"  {len(result.subgraphs)} partition(s)\n")

    for sub in result.subgraphs:
        engine = _ENGINE_NAME.get(sub.engine, str(sub.engine))
        width  = 60
        print('=' * width)
        print(f'  SUBGRAPH: {engine}')
        print('=' * width)

        print('\n  Resource Nodes:')
        for rn in sub.resource_nodes:
            label  = _RESOURCE_LABEL.get(rn.resource_type, '?')
            schema = _schema_str(rn.schema)
            schema_part = f'  schema={schema}' if schema else ''
            print(f'    [{label:15}]  {rn.id}  →  "{rn.resource_name}"{schema_part}')

        print('\n  Step Nodes:')
        for step in sub.step_nodes:
            summary = _step_summary(step)
            print(f'    {step.id:25}  {summary}')

        print('\n  Edges:')
        for edge in sub.edges:
            s = _schedule_str(edge.schedule)
            sched = f'  [SCHEDULE: {s!r}]' if s else ''
            print(f'    {edge.from_node}  →  {edge.to_node}{sched}')

        print()
