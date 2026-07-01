"""

entry point for the Dataflow parsing, semantic analysis, ADL proto translation

Phases:
1. Syntax check
2. Build symbol table and checks if there are duplicated names
3. structural checks on the edge graph
4. schema propagation and expression type checking
5. translation to adl proto
6. print proto


REMEMBER TO ADD: check that the consumers consumes the correct type:
DATA consumers can only consume flow that holds DATA (originated by DATA producer or STATE producer + map to data)
STATE consumers can only consume flow that holds STATE (originated by STATE producer or STREAM producer + map to state)
"""

import sys
import os

_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_root, 'generated'))
sys.path.insert(0, os.path.join(_root, 'proto', 'generated'))

from antlr4 import CommonTokenStream, FileStream, ParseTreeWalker
from antlr4.error.ErrorListener import ErrorListener

from DataflowLexer  import DataflowLexer
from DataflowParser import DataflowParser

from dsl.semantic.collector         import SymbolTableCollector
from dsl.semantic.graph_checker     import check_graph
from dsl.semantic.schema_propagator import propagate_and_check
from dsl.printer                    import DataflowPrinter
from dsl.ir.translator              import ADLTranslator
from dsl.ir.proto_printer           import print_dataflow
from dsl.visualizer                 import render_graph


class CollectingErrorListener(ErrorListener):
    def __init__(self):
        super().__init__()
        self.errors = []

    def syntaxError(self, recognizer, offendingSymbol, line, column, msg, e):
        self.errors.append(f"  line {line}:{column}  {msg}")


def _report_errors(phase: str, errors: list) -> bool:
    if errors:
        print(f"{phase} ERRORS:")
        for e in errors:
            print(e)
        print()
        return True
    print(f"{phase}: OK")
    return False


def _report_warnings(warnings: list) -> None:
    if warnings:
        print("WARNINGS:")
        for w in warnings:
            print(w)
        print()


def parse_file(path: str, graph_output: str | None = None, proto_output: str | None = None,
               graph_show_types: bool = True) -> bool:
    if not os.path.exists(path):
        print(f"ERROR: file not found: {path}")
        return False

    print(f"Parsing: {path}")
    print("=" * 60)

    #1: syntax
    input_stream = FileStream(path, encoding='utf-8')
    lexer        = DataflowLexer(input_stream)
    err_listener = CollectingErrorListener()
    lexer.removeErrorListeners()
    lexer.addErrorListener(err_listener)
    tokens = CommonTokenStream(lexer)
    parser = DataflowParser(tokens)
    parser.removeErrorListeners()
    parser.addErrorListener(err_listener)
    tree = parser.dataflow()

    if _report_errors("Syntax errors:", err_listener.errors):
        print("FAILED")
        return False

    #2: symbol collection
    walker    = ParseTreeWalker()
    collector = SymbolTableCollector()
    walker.walk(collector, tree)
    if _report_errors("Symbol collection errors:", collector.errors()):
        print("FAILED")
        return False
    table = collector.table

    #3: graph structure
    if _report_errors("Graph structure errors:", check_graph(table)):
        print("FAILED")
        return False

    #4: schema propagation + type checking
    schema_errors, warnings = propagate_and_check(table)
    _report_warnings(warnings)
    if _report_errors("Schema / type errors:", schema_errors):
        print("FAILED")
        return False

    print()
    print("Dataflow has beeen validated")
    print()

    # 5: translate to ADL proto which works as an IR
    print("translation to ADL proto (IR)...")
    translator = ADLTranslator(table)
    try:
        dataflow_proto = translator.translate(tree)
        print("Translation: OK")
    except Exception as e:
        print(f"Translation ERROR: {e}")
        import traceback
        traceback.print_exc()
        return False

    print()

    # 6: print the proto
    print("ADL Proto:")
    print("-" * 60)
    print_dataflow(dataflow_proto)
    print()

    # 7: optional binary proto serialization
    if proto_output is not None:
        with open(proto_output, 'wb') as f:
            f.write(dataflow_proto.SerializeToString())
        print(f"Proto serialized to: {proto_output}")

    # 8: optional graph rendering
    if graph_output is not None:
        graph_name = dataflow_proto.name or os.path.splitext(os.path.basename(path))[0]
        try:
            render_graph(table, graph_output, graph_name=graph_name, show_types=graph_show_types)
            print(f"Graph saved to: {graph_output}")
        except RuntimeError as e:
            print(f"Graph rendering failed: {e}")

    return True


def main():
    flags = [a for a in sys.argv[1:] if a.startswith('--')]
    args  = [a for a in sys.argv[1:] if not a.startswith('--')]

    if not args:
        print("Usage: python3 main.py <path_to_dataflow_file> [--parse-tree] [--graph[=<output.png>]] [--graph-pdf] [--graph-svg] [--graph-no-types] [--output=<output.pb>]")
        print()
        print("  --parse-tree          also print the ANTLR parse tree")
        print("  --graph               render the dataflow graph to <input>.png")
        print("  --graph=<file>        render the dataflow graph to the given path (format inferred from extension)")
        print("  --graph-pdf           render the dataflow graph to <input>.pdf (vector, ideal for LaTeX)")
        print("  --graph-svg           render the dataflow graph to <input>.svg (vector)")
        print("  --graph-no-types      omit component type annotations from graph node labels")
        print("  --output=<file>       write the ADL proto as binary protobuf to the given path")
        print()
        print("Examples:")
        print("  python3 main.py examples/temperature.dataflow")
        print("  python3 main.py examples/smart_office.dataflow --graph")
        print("  python3 main.py examples/smart_office.dataflow --graph-pdf")
        print("  python3 main.py examples/smart_office.dataflow --graph=out.pdf --output=out.pb")
        print("  python3 main.py examples/smart_office.dataflow --graph --graph-no-types")
        sys.exit(1)

    graph_output: str | None = None
    proto_output: str | None = None
    graph_show_types: bool = True
    for flag in flags:
        if flag == '--graph':
            graph_output = os.path.splitext(args[0])[0] + '.png'
        elif flag.startswith('--graph='):
            graph_output = flag[len('--graph='):]
        elif flag == '--graph-pdf':
            graph_output = os.path.splitext(args[0])[0] + '.pdf'
        elif flag == '--graph-svg':
            graph_output = os.path.splitext(args[0])[0] + '.svg'
        elif flag == '--graph-no-types':
            graph_show_types = False
        elif flag.startswith('--output='):
            proto_output = flag[len('--output='):]

    success = parse_file(args[0], graph_output=graph_output, proto_output=proto_output,
                         graph_show_types=graph_show_types)
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()