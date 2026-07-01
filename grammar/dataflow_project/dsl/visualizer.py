"""
dsl/visualizer.py
-----------------
Generates a Graphviz DOT representation of the dataflow graph from a
SymbolTable, then renders it to an image using the `dot` CLI.

Visual conventions:
  PRODUCER (DATA)  — green box
  PRODUCER (STATE) — teal box
  CONSUMER (DATA)  — salmon box
  CONSUMER (STATE) — orange box
  FILTER           — light-blue ellipse
  DERIVE           — light-blue ellipse
  SELECT           — light-blue ellipse
  WINDOW           — yellow ellipse
  AGGREGATE        — yellow ellipse
  JOIN             — plum diamond
  MAP_TO_STATE     — cyan ellipse
  MAP_TO_DATA      — cyan ellipse

Edges with a schedule annotation show the schedule expression as a label.
"""

from __future__ import annotations
import os
import subprocess

from dsl.semantic.symbol_table import SymbolTable, NodeKind, PipelineMode


_NODE_STYLE: dict[NodeKind, dict] = {
    NodeKind.PRODUCER:      {"shape": "box",     "style": "filled", "fillcolor": "lightgreen"},
    NodeKind.CONSUMER:      {"shape": "box",     "style": "filled", "fillcolor": "lightsalmon"},
    NodeKind.FILTER:        {"shape": "ellipse", "style": "filled", "fillcolor": "lightblue"},
    NodeKind.DERIVE:        {"shape": "ellipse", "style": "filled", "fillcolor": "lightblue"},
    NodeKind.SELECT:        {"shape": "ellipse", "style": "filled", "fillcolor": "lightblue"},
    NodeKind.WINDOW:        {"shape": "ellipse", "style": "filled", "fillcolor": "lightyellow"},
    NodeKind.AGGREGATE:     {"shape": "ellipse", "style": "filled", "fillcolor": "lightyellow"},
    NodeKind.JOIN:          {"shape": "diamond", "style": "filled", "fillcolor": "plum"},
    NodeKind.MAP_TO_STATE:  {"shape": "ellipse", "style": "filled", "fillcolor": "lightcyan"},
    NodeKind.MAP_TO_DATA:   {"shape": "ellipse", "style": "filled", "fillcolor": "lightcyan"},
}

_KIND_LABEL: dict[NodeKind, str] = {
    NodeKind.PRODUCER:     "producer",
    NodeKind.CONSUMER:     "consumer",
    NodeKind.FILTER:       "filter",
    NodeKind.DERIVE:       "derive",
    NodeKind.SELECT:       "select",
    NodeKind.WINDOW:       "window",
    NodeKind.AGGREGATE:    "aggregate",
    NodeKind.JOIN:         "join",
    NodeKind.MAP_TO_STATE: "map_to_state",
    NodeKind.MAP_TO_DATA:  "map_to_data",
}


def _dot_attrs(attrs: dict) -> str:
    return ", ".join(f'{k}="{v}"' for k, v in attrs.items())


def build_dot(table: SymbolTable, graph_name: str = "dataflow",
              show_types: bool = True) -> str:
    lines: list[str] = [
        f'digraph "{graph_name}" {{',
        '    rankdir=LR;',
        '    node [fontname="Helvetica", fontsize=11];',
        '    edge [fontname="Helvetica", fontsize=9];',
        '',
    ]

    # subgraphs to cluster producers and consumers vertically
    producers = [n for n in table.nodes.values() if n.kind == NodeKind.PRODUCER]
    consumers = [n for n in table.nodes.values() if n.kind == NodeKind.CONSUMER]

    if producers:
        lines.append('    subgraph cluster_producers {')
        lines.append('        label="Producers"; style=dashed; color=gray;')
        for nd in producers:
            attrs = dict(_NODE_STYLE[nd.kind])
            mode_str = str(nd.mode) if nd.mode else "DATA"
            attrs["fillcolor"] = "lightgreen" if nd.mode == PipelineMode.DATA else "mediumaquamarine"
            if show_types:
                label = f"{nd.name}\\nproducer ({mode_str})"
            else:
                label = nd.name
            attrs["label"] = label
            lines.append(f'        "{nd.name}" [{_dot_attrs(attrs)}];')
        lines.append('    }')
        lines.append('')

    if consumers:
        lines.append('    subgraph cluster_consumers {')
        lines.append('        label="Consumers"; style=dashed; color=gray;')
        for nd in consumers:
            attrs = dict(_NODE_STYLE[nd.kind])
            mode_str = str(nd.mode) if nd.mode else "DATA"
            attrs["fillcolor"] = "lightsalmon" if nd.mode == PipelineMode.DATA else "sandybrown"
            if show_types:
                label = f"{nd.name}\\nconsumer ({mode_str})"
            else:
                label = nd.name
            attrs["label"] = label
            lines.append(f'        "{nd.name}" [{_dot_attrs(attrs)}];')
        lines.append('    }')
        lines.append('')

    # action component nodes
    for nd in table.nodes.values():
        if nd.kind in (NodeKind.PRODUCER, NodeKind.CONSUMER):
            continue
        attrs = dict(_NODE_STYLE[nd.kind])
        if show_types:
            label = f"{nd.name}\\n({_KIND_LABEL[nd.kind]})"
        else:
            label = nd.name
        attrs["label"] = label
        lines.append(f'    "{nd.name}" [{_dot_attrs(attrs)}];')

    lines.append('')

    # edges
    for from_node, to_node, schedule in table.edges:
        if schedule:
            label = schedule.strip("\"'")
            lines.append(
                f'    "{from_node}" -> "{to_node}" [label="{label}"];'
            )
        else:
            lines.append(f'    "{from_node}" -> "{to_node}";')

    lines.append('}')
    return '\n'.join(lines)


_EXT_TO_FMT = {
    ".png": "png",
    ".pdf": "pdf",
    ".svg": "svg",
    ".eps": "eps",
    ".ps":  "ps",
}


def render_graph(table: SymbolTable, output_path: str,
                 graph_name: str = "dataflow",
                 fmt: str | None = None,
                 show_types: bool = True) -> None:
    """
    Write DOT source to <output_path>.dot and render to <output_path>
    using the `dot` command.  Raises RuntimeError if `dot` is not found
    or rendering fails.

    The output format is inferred from the file extension (.png, .pdf,
    .svg, .eps) when `fmt` is not given explicitly.
    """
    if fmt is None:
        ext = os.path.splitext(output_path)[1].lower()
        fmt = _EXT_TO_FMT.get(ext, "png")

    dot_source = build_dot(table, graph_name, show_types=show_types)
    dot_path   = output_path + ".dot"

    with open(dot_path, 'w', encoding='utf-8') as f:
        f.write(dot_source)

    try:
        result = subprocess.run(
            ["dot", f"-T{fmt}", dot_path, "-o", output_path],
            capture_output=True, text=True
        )
    except FileNotFoundError:
        raise RuntimeError(
            "Graphviz `dot` command not found. "
            "Install it with: sudo apt install graphviz"
        )

    if result.returncode != 0:
        raise RuntimeError(f"dot rendering failed:\n{result.stderr}")

    os.remove(dot_path)
