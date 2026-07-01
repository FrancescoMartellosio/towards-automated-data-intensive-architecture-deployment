"""
router/visualizer.py
--------------------
Generates a Graphviz DOT graph of the full DataflowSubgraphs result and
renders it to an image using the `dot` CLI.

Visual conventions
──────────────────
  Each engine partition is a labelled cluster with its own background tint:
    SPARK_STREAMING  — blue   (#D6EAF8 fill, #2E86C1 border)
    SPARK_BATCH      — orange (#FDEBD0 fill, #CA6F1E border)
    POSTGRESQL_MV    — green  (#D5F5E3 fill, #1E8449 border)

  Within a cluster, node shape/fill depends on type:
    kafka_source / kv_source   — box,     partition tint
    kafka_sink   / kv_sink     — box,     partition tint  (bold border)
    step nodes                 — ellipse, partition tint
    handoff_source/sink        — diamond, gold fill (#F9E79F), red border — highlighted

  Cross-partition handoff channels are drawn as dashed red arrows between the
  matching sink and source nodes, annotated with the channel name.
  `constraint=false` keeps them from distorting the left-to-right rank layout.
"""

from __future__ import annotations
import os
import subprocess
import sys

_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_root, '..', 'proto', 'generated'))
sys.path.insert(0, os.path.join(_root, '..', '..', 'dataflow_project', 'proto', 'generated'))

import adl_pb2        as adl_pb
import assignment_pb2 as asgn
import subgraph_pb2   as sg


# per-engine palette 

_ENGINE_PALETTE = {
    asgn.SPARK_STREAMING: {
        'cluster_fill':   '#D6EAF8',
        'cluster_border': '#2E86C1',
        'node_fill':      '#AED6F1',
        'label':          'SPARK STREAMING',
    },
    asgn.SPARK_BATCH: {
        'cluster_fill':   '#FDEBD0',
        'cluster_border': '#CA6F1E',
        'node_fill':      '#F5CBA7',
        'label':          'SPARK BATCH',
    },
    asgn.POSTGRESQL_MV: {
        'cluster_fill':   '#D5F5E3',
        'cluster_border': '#1E8449',
        'node_fill':      '#A9DFBF',
        'label':          'POSTGRESQL MV',
    },
}

_DEFAULT_PALETTE = {
    'cluster_fill':   '#F2F3F4',
    'cluster_border': '#717D7E',
    'node_fill':      '#D7DBDD',
    'label':          'UNKNOWN',
}

#  handoff style 

_HANDOFF_ATTRS = {
    'shape':     'box',
    'style':     '"filled,bold"',
    'fillcolor': '"#F9E79F"',
    'color':     '"#E74C3C"',
    'penwidth':  '2',
}

_HANDOFF_EDGE_STYLE = (
    'style=dashed, color="#E74C3C", penwidth=1.5, '
    'fontcolor="#E74C3C", constraint=false'
)

#  resource type labels 

_RESOURCE_LABEL = {
    sg.KAFKA_SOURCE:          'kafka source',
    sg.KAFKA_SINK:            'kafka sink',
    sg.KV_STORE_SOURCE:       'kv source',
    sg.KV_STORE_SINK:         'kv sink',
    sg.HANDOFF_KAFKA_SOURCE:  'kafka handoff source',
    sg.HANDOFF_KAFKA_SINK:    'kafka handoff sink',
    sg.HANDOFF_KV_SOURCE:     'kv handoff source',
    sg.HANDOFF_KV_SINK:       'kv handoff sink',
}

_HANDOFF_TYPES = {
    sg.HANDOFF_KAFKA_SOURCE, sg.HANDOFF_KAFKA_SINK,
    sg.HANDOFF_KV_SOURCE,    sg.HANDOFF_KV_SINK,
}

_RESOURCE_BORDER = {
    sg.KAFKA_SINK:    'penwidth=2',
    sg.KV_STORE_SINK: 'penwidth=2',
}

#  step operation labels 

def _schedule_str(schedule) -> str:
    which = schedule.WhichOneof('trigger')
    if which == 'cron':
        return schedule.cron
    if which == 'interval':
        return schedule.interval
    return ''


def _step_kind(step) -> str:
    return step.WhichOneof('operation') or '?'


#  DOT helpers 

def _q(s: str) -> str:
    """Quote a DOT identifier."""
    return '"' + s.replace('"', '\\"') + '"'


def _node_line(node_id: str, attrs: dict, indent: str = '        ') -> str:
    attr_str = ', '.join(f'{k}={v}' for k, v in attrs.items())
    return f'{indent}{_q(node_id)} [{attr_str}];'


#  main DOT builder 

def build_dot(result: sg.DataflowSubgraphs) -> str:
    lines: list[str] = [
        f'digraph {_q(result.dataflow_name)} {{',
        '    rankdir=LR;',
        '    compound=true;',
        '    node [fontname="Helvetica", fontsize=10];',
        '    edge [fontname="Helvetica", fontsize=9];',
        '',
    ]

    # collect handoff channel pairs for cross-partition edges
    # channel_name → { 'sink': node_id, 'source': node_id }
    handoff_channels: dict[str, dict] = {}

    for sub in result.subgraphs:
        palette = _ENGINE_PALETTE.get(sub.engine, _DEFAULT_PALETTE)
        node_fill   = palette['node_fill']
        cluster_idx = list(_ENGINE_PALETTE).index(sub.engine) if sub.engine in _ENGINE_PALETTE else 99
        cluster_id  = f'cluster_{cluster_idx}'

        lines.append(f'    subgraph {cluster_id} {{')
        lines.append(f'        label={_q(palette["label"])};')
        lines.append(f'        style=filled;')
        lines.append(f'        fillcolor={_q(palette["cluster_fill"])};')
        lines.append(f'        color={_q(palette["cluster_border"])};')
        lines.append(f'        penwidth=2;')
        lines.append('')

        # resource nodes
        for rn in sub.resource_nodes:
            rtype = rn.resource_type
            if rtype in _HANDOFF_TYPES:
                # register for cross-partition edge later
                channel = rn.resource_name
                if channel not in handoff_channels:
                    handoff_channels[channel] = {}
                key = 'sink' if rtype in (sg.HANDOFF_KAFKA_SINK, sg.HANDOFF_KV_SINK) else 'source'
                handoff_channels[channel][key] = rn.id

                transport = 'kv' if rtype in (sg.HANDOFF_KV_SINK, sg.HANDOFF_KV_SOURCE) else 'kafka'
                short = rn.id.replace('handoff_', '').replace('__sink', ' ⇣').replace('__source', ' ⇡')
                label = f'handoff [{transport}]\\n{short}'
                lines.append(_node_line(rn.id, {
                    'label': _q(label),
                    **_HANDOFF_ATTRS,
                }))
            else:
                type_label = _RESOURCE_LABEL.get(rtype, str(rtype))
                label      = f'{rn.id}\\n[{type_label}]\\n{rn.resource_name}'
                extra_border = _RESOURCE_BORDER.get(rtype, 'penwidth=1')
                lines.append(_node_line(rn.id, {
                    'label':     _q(label),
                    'shape':     'box',
                    'style':     '"filled"',
                    'fillcolor': _q(node_fill),
                    extra_border.split('=')[0]: extra_border.split('=')[1],
                }))

        # step nodes
        for step in sub.step_nodes:
            kind  = _step_kind(step)
            label = f'{step.id}\\n({kind})'
            lines.append(_node_line(step.id, {
                'label':     _q(label),
                'shape':     'ellipse',
                'style':     '"filled"',
                'fillcolor': _q(node_fill),
            }))

        lines.append('')

        # intra-partition edges
        for edge in sub.edges:
            s = _schedule_str(edge.schedule)
            sched = f' [label={_q(s)}]' if s else ''
            lines.append(f'        {_q(edge.from_node)} -> {_q(edge.to_node)}{sched};')

        lines.append('    }')
        lines.append('')

    # cross-partition handoff edges
    if handoff_channels:
        lines.append('    // cross-partition handoff channels')
        for channel, endpoints in handoff_channels.items():
            sink_id   = endpoints.get('sink')
            source_id = endpoints.get('source')
            if sink_id and source_id:
                lines.append(
                    f'    {_q(sink_id)} -> {_q(source_id)} '
                    f'[label={_q(channel)}, {_HANDOFF_EDGE_STYLE}];'
                )
        lines.append('')

    lines.append('}')
    return '\n'.join(lines)


#  renderer 

_EXT_TO_FMT = {
    '.png': 'png',
    '.pdf': 'pdf',
    '.svg': 'svg',
    '.eps': 'eps',
    '.ps':  'ps',
}


def _fmt_from_path(path: str, default: str = 'png') -> str:
    ext = os.path.splitext(path)[1].lower()
    return _EXT_TO_FMT.get(ext, default)


def _render_dot(dot_source: str, output_path: str, fmt: str | None = None) -> None:
    if fmt is None:
        fmt = _fmt_from_path(output_path)
    dot_path = output_path + '.dot'
    with open(dot_path, 'w', encoding='utf-8') as f:
        f.write(dot_source)
    try:
        proc = subprocess.run(
            ['dot', f'-T{fmt}', dot_path, '-o', output_path],
            capture_output=True, text=True,
        )
    except FileNotFoundError:
        raise RuntimeError(
            '`dot` not found. Install Graphviz: sudo apt install graphviz'
        )
    if proc.returncode != 0:
        raise RuntimeError(f'dot rendering failed:\n{proc.stderr}')
    os.remove(dot_path)


def render_graph(result: sg.DataflowSubgraphs, output_path: str,
                 fmt: str | None = None) -> None:
    """Render the full multi-partition graph to a single image."""
    _render_dot(build_dot(result), output_path, fmt)


#  per-subgraph DOT builder and renderer 

def _engine_label(engine: int) -> str:
    return _ENGINE_PALETTE.get(engine, _DEFAULT_PALETTE)['label'].replace(' ', '_')


def build_subgraph_dot(subgraph: sg.Subgraph) -> str:
    palette   = _ENGINE_PALETTE.get(subgraph.engine, _DEFAULT_PALETTE)
    node_fill = palette['node_fill']

    lines: list[str] = [
        f'digraph {_q(_engine_label(subgraph.engine))} {{',
        '    rankdir=LR;',
        f'    bgcolor={_q(palette["cluster_fill"])};',
        '    node [fontname="Helvetica", fontsize=10];',
        '    edge [fontname="Helvetica", fontsize=9];',
        '',
    ]

    for rn in subgraph.resource_nodes:
        rtype = rn.resource_type
        if rtype in _HANDOFF_TYPES:
            transport = 'kv' if rtype in (sg.HANDOFF_KV_SINK, sg.HANDOFF_KV_SOURCE) else 'kafka'
            short = rn.id.replace('handoff_', '').replace('__sink', ' ⇣').replace('__source', ' ⇡')
            label = f'handoff [{transport}]\\n{short}'
            lines.append(_node_line(rn.id, {'label': _q(label), **_HANDOFF_ATTRS}, '    '))
        else:
            type_label = _RESOURCE_LABEL.get(rtype, str(rtype))
            label      = f'{rn.id}\\n[{type_label}]\\n{rn.resource_name}'
            extra      = _RESOURCE_BORDER.get(rtype, 'penwidth=1')
            lines.append(_node_line(rn.id, {
                'label':     _q(label),
                'shape':     'box',
                'style':     '"filled"',
                'fillcolor': _q(node_fill),
                extra.split('=')[0]: extra.split('=')[1],
            }, '    '))

    for step in subgraph.step_nodes:
        label = f'{step.id}\\n({_step_kind(step)})'
        lines.append(_node_line(step.id, {
            'label':     _q(label),
            'shape':     'ellipse',
            'style':     '"filled"',
            'fillcolor': _q(node_fill),
        }, '    '))

    lines.append('')

    for edge in subgraph.edges:
        s     = _schedule_str(edge.schedule)
        sched = f' [label={_q(s)}]' if s else ''
        lines.append(f'    {_q(edge.from_node)} -> {_q(edge.to_node)}{sched};')

    lines.append('}')
    return '\n'.join(lines)


def render_subgraphs_split(result: sg.DataflowSubgraphs, base_path: str,
                           fmt: str | None = None) -> list[str]:
    """
    Render one image per subgraph.  Output paths are derived by inserting the
    engine name before the file extension:
        smart_office.png  →  smart_office_SPARK_STREAMING.png  etc.
        smart_office.pdf  →  smart_office_SPARK_STREAMING.pdf  etc.
    Format is inferred from the extension of base_path when not given.
    Returns the list of paths written.
    """
    root, ext = os.path.splitext(base_path)
    if not ext:
        resolved_fmt = fmt or 'png'
        ext = f'.{resolved_fmt}'
    written: list[str] = []
    for sub in result.subgraphs:
        path = f'{root}_{_engine_label(sub.engine)}{ext}'
        _render_dot(build_subgraph_dot(sub), path, fmt)
        written.append(path)
    return written


#  input assignment graph 

_OP_SHAPE = {
    'filter':       'ellipse',
    'derive':       'ellipse',
    'select':       'ellipse',
    'window':       'ellipse',
    'aggregate':    'ellipse',
    'join':         'diamond',
    'map_to_state': 'ellipse',
    'map_to_data':  'ellipse',
}


def build_assignment_dot(assignment) -> str:
    """
    Build a DOT graph of the original ADL dataflow coloured by engine assignment.
    Mirrors the dataflow_project visualizer style: producers and consumers in
    dashed-border clusters, per-operation shapes for steps, engine fill colour.
    """
    adl        = assignment.dataflow
    engine_map = {ea.node_id: ea.engine for ea in assignment.engine_assignments}

    producers = [n for n in adl.nodes if n.HasField('producer')]
    consumers = [n for n in adl.nodes if n.HasField('consumer')]
    steps     = [n for n in adl.nodes if n.HasField('step')]

    lines: list[str] = [
        f'digraph "{adl.name}" {{',
        '    rankdir=LR;',
        '    node [fontname="Helvetica", fontsize=11];',
        '    edge [fontname="Helvetica", fontsize=9];',
        '',
    ]

    if producers:
        lines.append('    subgraph cluster_producers {')
        lines.append('        label="Producers"; style=dashed; color=gray;')
        for n in producers:
            fill  = 'lightgreen' if n.producer.mode == adl_pb.DATA else 'mediumaquamarine'
            label = f'{n.id}\\nproducer ({adl_pb.PipelineMode.Name(n.producer.mode)})'
            lines.append(f'        "{n.id}" [shape=box, style=filled, fillcolor="{fill}", label="{label}"];')
        lines.append('    }')
        lines.append('')

    if consumers:
        lines.append('    subgraph cluster_consumers {')
        lines.append('        label="Consumers"; style=dashed; color=gray;')
        for n in consumers:
            fill  = 'lightsalmon' if n.consumer.mode == adl_pb.DATA else 'sandybrown'
            label = f'{n.id}\\nconsumer ({adl_pb.PipelineMode.Name(n.consumer.mode)})'
            lines.append(f'        "{n.id}" [shape=box, style=filled, fillcolor="{fill}", label="{label}"];')
        lines.append('    }')
        lines.append('')

    for n in steps:
        kind    = n.step.WhichOneof('operation') or '?'
        shape   = _OP_SHAPE.get(kind, 'ellipse')
        engine  = engine_map.get(n.id)
        palette = _ENGINE_PALETTE.get(engine, _DEFAULT_PALETTE)
        label   = f'{n.id}\\n({kind})\\n[{palette["label"]}]'
        lines.append(
            f'    "{n.id}" [shape={shape}, style=filled, '
            f'fillcolor="{palette["node_fill"]}", color="{palette["cluster_border"]}", '
            f'label="{label}"];'
        )

    lines.append('')

    for edge in adl.edges:
        sched = f' [label="{edge.schedule}"]' if edge.schedule else ''
        lines.append(f'    "{edge.from_node}" -> "{edge.to_node}"{sched};')

    lines.append('}')
    return '\n'.join(lines)


def render_assignment_graph(assignment, output_path: str, fmt: str | None = None) -> None:
    """Render the ADL input graph with nodes coloured by engine assignment."""
    _render_dot(build_assignment_dot(assignment), output_path, fmt)
