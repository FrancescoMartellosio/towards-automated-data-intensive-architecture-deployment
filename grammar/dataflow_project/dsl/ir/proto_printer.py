"""
dataflow/ir/proto_printer.py
-----------------------------
Human-readable printer for an adl_pb2.Dataflow proto message.

This is separate from the parse-tree printer (dataflow/printer.py).
That printer walks the ANTLR parse tree.
This printer walks the proto message — useful for verifying the
translator produced the correct output.

Usage:
    from dataflow.ir.proto_printer import print_dataflow
    print_dataflow(dataflow_proto)
"""

from __future__ import annotations
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'proto', 'generated'))
import proto.generated.adl_pb2 as adl


def print_dataflow(df: adl.Dataflow, file=None) -> None:
    """Print the Dataflow proto in a readable format."""
    out = file or sys.stdout
    p   = _Printer(out)
    p.dataflow(df)


class _Printer:

    def __init__(self, out):
        self._out    = out
        self._indent = 0

    def _p(self, text: str) -> None:
        print("  " * self._indent + text, file=self._out)

    def _indent_ctx(self):
        return _IndentContext(self)

    #  dataflow 

    def dataflow(self, df: adl.Dataflow) -> None:
        self._p(f"dataflow {df.name} {{")
        with self._indent_ctx():
            producers  = [n for n in df.nodes if n.HasField('producer')]
            consumers  = [n for n in df.nodes if n.HasField('consumer')]
            steps      = [n for n in df.nodes if n.HasField('step')]

            if producers:
                self._p("-- producers")
                for node in producers:
                    self.producer(node.id, node.producer)
                self._p("")

            if steps:
                self._p("-- action components")
                for node in steps:
                    self.step(node.step)
                self._p("")

            if consumers:
                self._p("-- consumers")
                for node in consumers:
                    self.consumer(node.id, node.consumer)
                self._p("")

            if df.edges:
                self._p("-- edges")
                for edge in df.edges:
                    self.edge(edge)

        self._p("}")

    #  producer  

    def producer(self, node_id: str, p: adl.Producer) -> None:
        mode = adl.PipelineMode.Name(p.mode)
        freq = adl.FrequencyVal.Name(p.frequency).lower()
        self._p(f"producer {node_id} {mode} frequency: {freq} {{")
        with self._indent_ctx():
            for fd in p.schema:
                self._p(f"{fd.name} : {_field_type_name(fd.type)}")
        self._p("}")

    #  consumer 

    def consumer(self, node_id: str, c: adl.Consumer) -> None:
        mode     = adl.PipelineMode.Name(c.mode)
        freq     = adl.FrequencyVal.Name(c.frequency).lower()
        delivery = _delivery_name(c.delivery)
        schema   = ""
        if c.schema:
            fields = ", ".join(
                f"{fd.name}: {_field_type_name(fd.type)}" for fd in c.schema
            )
            schema = f" {{{fields}}}"
        self._p(f"consumer {node_id} {mode} frequency: {freq}"
                f" delivery: {delivery}{schema}")

    #  step dispatch 

    def step(self, s: adl.Step) -> None:
        which = s.WhichOneof('operation')
        {
            'filter':       self._filter,
            'derive':       self._derive,
            'select':       self._select,
            'window':       self._window,
            'aggregate':    self._aggregate,
            'join':         self._join,
            'map_to_state': self._map_to_state,
            'map_to_data':  self._map_to_data,
        }[which](s)

    #  individual steps 

    def _filter(self, s: adl.Step) -> None:
        self._p(f"filter {s.id} {{")
        with self._indent_ctx():
            self._p(expr_str(s.filter.predicate))
        self._p("}")

    def _derive(self, s: adl.Step) -> None:
        self._p(f"derive {s.id} {{")
        with self._indent_ctx():
            for de in s.derive.expressions:
                self._p(f"{expr_str(de.transform)}  AS  {de.output_column}")
        self._p("}")

    def _select(self, s: adl.Step) -> None:
        cols = ", ".join(s.select.columns) if s.select.columns else "*"
        self._p(f"select {s.id} {{ {cols} }}")

    def _window(self, s: adl.Step) -> None:
        w     = s.window
        slide = f", SLIDE {w.slide!r}" if w.slide else ""
        self._p(f"window {s.id} {{ {w.duration!r}, {w.time_column}{slide} }}")

    def _aggregate(self, s: adl.Step) -> None:
        self._p(f"aggregate {s.id} {{")
        with self._indent_ctx():
            if s.aggregate.group_by:
                self._p(f"GROUP BY {', '.join(s.aggregate.group_by)}")
            for ae in s.aggregate.aggs:
                func  = adl.AggFunc.Name(ae.function)
                inp   = expr_str(ae.input) if ae.HasField('input') else '*'
                self._p(f"{func}({inp})  AS  {ae.output_name}")
        self._p("}")

    def _join(self, s: adl.Step) -> None:
        j    = s.join
        jt   = adl.JoinType.Name(j.join_type)
        self._p(f"join {s.id} {{")
        with self._indent_ctx():
            self._p(f"ON {j.left_key} = {j.right_key}  TYPE {jt}")
            self._p("(inputs resolved from edges)")
        self._p("}")

    def _map_to_state(self, s: adl.Step) -> None:
        m  = s.map_to_state
        op = adl.StateOperation.Name(m.operation)
        self._p(f"map_to_state {s.id} {{")
        with self._indent_ctx():
            self._p(f"KEY {m.key_column}  VALUE {m.value_column}  USING {op}")
        self._p("}")

    def _map_to_data(self, s: adl.Step) -> None:
        op = adl.StreamOperator.Name(s.map_to_data.operator)
        self._p(f"map_to_data {s.id} {{ {op} }}")

    #  edges 

    def edge(self, e: adl.Edge) -> None:
        schedule = f"  [SCHEDULE: {e.schedule!r}]" if e.schedule else ""
        self._p(f"edge {e.from_node}  ->  {e.to_node}{schedule}")


#  expression printer 

def expr_str(expr: adl.Expression) -> str:
    """Render an Expression proto as a human-readable string."""
    which = expr.WhichOneof('expr')

    if which == 'column_ref':
        return expr.column_ref.name

    if which == 'literal':
        lit   = expr.literal
        which_lit = lit.WhichOneof('value')
        if which_lit == 'string_val': return repr(lit.string_val)
        if which_lit == 'double_val': return str(lit.double_val)
        if which_lit == 'int_val':    return str(lit.int_val)
        if which_lit == 'bool_val':   return str(lit.bool_val).upper()
        return '?'

    if which == 'comparison':
        c  = expr.comparison
        op = adl.CompareOp.Name(c.operator)
        op_str = {'EQ':'=','NEQ':'!=','GT':'>','LT':'<','GTE':'>=','LTE':'<='}.get(op, op)
        return f"{expr_str(c.left)} {op_str} {expr_str(c.right)}"

    if which == 'logical':
        lg  = expr.logical
        op  = adl.LogicalOperator.Name(lg.operator)
        if op == 'NOT':
            return f"NOT {expr_str(lg.operands[0])}"
        sep = f" {op} "
        return sep.join(expr_str(o) for o in lg.operands)

    if which == 'arithmetic':
        a   = expr.arithmetic
        op  = adl.ArithmeticOp.Name(a.operator)
        op_str = {'ADD':'+','SUBTRACT':'-','MULTIPLY':'*','DIVIDE':'/'}.get(op, op)
        return f"{expr_str(a.left)} {op_str} {expr_str(a.right)}"

    if which == 'between':
        b = expr.between
        return f"{expr_str(b.value)} BETWEEN {expr_str(b.lower)} AND {expr_str(b.upper)}"

    if which == 'is_null':
        n   = expr.is_null
        neg = " NOT" if n.negated else ""
        return f"{expr_str(n.operand)} IS{neg} NULL"

    if which == 'case_expr':
        return _case_str(expr.case_expr)

    if which == 'function':
        f    = expr.function
        args = ", ".join(expr_str(a) for a in f.args)
        return f"{f.name}({args})"

    return '?'


def _case_str(case: adl.CaseExpr) -> str:
    parts = ["CASE"]
    if case.HasField('subject'):
        parts.append(expr_str(case.subject))
    for w in case.whens:
        parts.append(f"WHEN {expr_str(w.condition)} THEN {expr_str(w.result)}")
    if case.HasField('else_expr'):
        parts.append(f"ELSE {expr_str(case.else_expr)}")
    parts.append("END")
    return " ".join(parts)


#  helpers  

def _field_type_name(ft: int) -> str:
    return {
        adl.DOUBLE:    'DOUBLE',
        adl.LONG:      'LONG',
        adl.STRING:    'STRING_TYPE',
        adl.BOOLEAN:   'BOOLEAN',
        adl.TIMESTAMP: 'TIMESTAMP',
    }.get(ft, 'UNKNOWN')


def _delivery_name(d: int) -> str:
    return {
        adl.AT_MOST_ONCE:  'at_most_once',
        adl.AT_LEAST_ONCE: 'at_least_once',
        adl.EXACTLY_ONCE:  'exactly_once',
    }.get(d, 'unknown')


class _IndentContext:
    def __init__(self, printer: _Printer):
        self._p = printer

    def __enter__(self):
        self._p._indent += 1

    def __exit__(self, *_):
        self._p._indent -= 1