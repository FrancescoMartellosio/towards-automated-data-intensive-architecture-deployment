"""
Subgraph Router
---------------
Entry point.

Phases:
  1. Load a serialized ADL Dataflow proto and a serialized Assignments proto
  2. Partition nodes by engine and classify edges
  3. Assemble one self-contained Subgraph proto per partition
  4. Pretty-print the result

Usage:
  python3 main.py --input=<adl.pb> --assignments=<assignments.pb>
  python3 main.py --input=<adl.pb> --assignments=<assignments.pb> --graph
  python3 main.py --input=<adl.pb> --assignments=<assignments.pb> --graph=<file.png>
  python3 main.py --input=<adl.pb> --assignments=<assignments.pb> --graph-split[=<base.png>]
  python3 main.py --input=<adl.pb> --assignments=<assignments.pb> --graph-input[=<file.png>]
  python3 main.py --input=<adl.pb> --assignments=<assignments.pb> --output=<file.pb>

Generate an assignments file for a dataflow with:
  python3 examples/smart_office.py --output=smart_office_assignments.pb
"""

import sys
import os

_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_root, 'proto', 'generated'))
sys.path.insert(0, os.path.join(_root, '..', 'dataflow_project', 'proto', 'generated'))

import adl_pb2        as adl_pb
import assignment_pb2 as asgn

from router.partitioner       import partition
from router.subgraph_builder  import build_subgraphs
from router.printer           import print_assignments, print_subgraphs
from router.visualizer        import render_graph, render_subgraphs_split, render_assignment_graph


def _load_adl(path: str) -> adl_pb.Dataflow:
    with open(path, 'rb') as f:
        proto = adl_pb.Dataflow()
        proto.ParseFromString(f.read())
    return proto


def _load_assignments(path: str) -> asgn.Assignments:
    with open(path, 'rb') as f:
        proto = asgn.Assignments()
        proto.ParseFromString(f.read())
    return proto


def _build_dataflow_assignment(adl_proto, assignments: asgn.Assignments) -> asgn.DataflowAssignment:
    da = asgn.DataflowAssignment()
    da.dataflow.CopyFrom(adl_proto)
    da.engine_assignments.extend(assignments.engine.engine_assignments)
    da.storage_assignments.extend(assignments.storage)
    return da


def main() -> None:
    # ── parse flags ───────────────────────────────────────────────────────────
    input_path:          str | None = None
    assignments_path:    str | None = None
    graph_output:        str | None = None
    graph_split_output:  str | None = None
    graph_input_output:  str | None = None
    proto_output:        str | None = None

    for arg in sys.argv[1:]:
        if arg.startswith('--input='):
            input_path = arg[len('--input='):]
        elif arg.startswith('--assignments='):
            assignments_path = arg[len('--assignments='):]
        elif arg == '--graph':
            graph_output = 'subgraphs.png'
        elif arg.startswith('--graph='):
            graph_output = arg[len('--graph='):]
        elif arg == '--graph-pdf':
            graph_output = 'subgraphs.pdf'
        elif arg == '--graph-split':
            graph_split_output = 'subgraphs.png'
        elif arg.startswith('--graph-split='):
            graph_split_output = arg[len('--graph-split='):]
        elif arg == '--graph-split-pdf':
            graph_split_output = 'subgraphs.pdf'
        elif arg == '--graph-input':
            graph_input_output = 'dataflow_input.png'
        elif arg.startswith('--graph-input='):
            graph_input_output = arg[len('--graph-input='):]
        elif arg == '--graph-input-pdf':
            graph_input_output = 'dataflow_input.pdf'
        elif arg.startswith('--output='):
            proto_output = arg[len('--output='):]

    if not input_path or not assignments_path:
        print("Usage: python3 main.py --input=<adl.pb> --assignments=<assignments.pb> [options]")
        print()
        print("  --output=<file.pb>       write DataflowSubgraphs as binary protobuf")
        print("  --graph[=<file>]         render combined subgraph graph (format from extension)")
        print("  --graph-pdf              render combined subgraph graph as PDF (vector, for LaTeX)")
        print("  --graph-split[=<base>]   render one image per subgraph (format from extension)")
        print("  --graph-split-pdf        render one PDF per subgraph")
        print("  --graph-input[=<file>]   render input ADL graph coloured by engine")
        print("  --graph-input-pdf        render input ADL graph as PDF")
        print()
        print("Generate an assignments file with:")
        print("  python3 examples/smart_office.py --output=smart_office_assignments.pb")
        sys.exit(1)

    # ── load inputs ───────────────────────────────────────────────────────────
    print(f"Loading ADL proto      : {input_path}")
    adl_proto = _load_adl(input_path)

    print(f"Loading assignments    : {assignments_path}")
    assignments = _load_assignments(assignments_path)

    print()
    print_assignments(assignments)

    # ── partition ─────────────────────────────────────────────────────────────
    print("Partitioning graph …")
    part = partition(adl_proto, assignments.engine)
    print(f"  {len(part.engine_to_steps)} engine partition(s)")
    print(f"  {len(part.cross_edges)} cross-partition edge(s)")
    print()

    # ── build subgraphs ───────────────────────────────────────────────────────
    print("Building subgraphs …")
    assignment = _build_dataflow_assignment(adl_proto, assignments)
    result = build_subgraphs(assignment, part)
    print()

    print_subgraphs(result)

    # ── outputs ───────────────────────────────────────────────────────────────
    if proto_output:
        with open(proto_output, 'wb') as f:
            f.write(result.SerializeToString())
        print(f"Subgraphs serialized to: {proto_output}")

    if graph_output:
        print(f"Rendering combined graph → {graph_output} …")
        try:
            render_graph(result, graph_output)
            print("  Done.")
        except RuntimeError as e:
            print(f"  WARNING: {e}", file=sys.stderr)

    if graph_input_output:
        print(f"Rendering input assignment graph → {graph_input_output} …")
        try:
            render_assignment_graph(assignment, graph_input_output)
            print("  Done.")
        except RuntimeError as e:
            print(f"  WARNING: {e}", file=sys.stderr)

    if graph_split_output:
        print(f"Rendering per-subgraph images (base: {graph_split_output}) …")
        try:
            paths = render_subgraphs_split(result, graph_split_output)
            for p in paths:
                print(f"  → {p}")
        except RuntimeError as e:
            print(f"  WARNING: {e}", file=sys.stderr)


if __name__ == '__main__':
    main()
