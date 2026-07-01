"""
dataflow/printer.py
--------------------
Debug pretty-printer. Walks the parse tree and prints a structured
human-readable summary. Used during development to verify parsing.
Not used in production — the IR builder (dataflow/ir/builder.py) is
the production tree walker.
"""

from __future__ import annotations
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'generated'))

from DataflowListener import DataflowListener


class DataflowPrinter(DataflowListener):

    def __init__(self):
        self._indent = 0

    def _p(self, text: str):
        print("  " * self._indent + text)

    def _name(self, ctx) -> str:
        return ctx.getText()

    def _first_name(self, ctx) -> str:
        names = ctx.name()
        if isinstance(names, list):
            return names[0].getText()
        return names.getText()

    #  dataflow 

    def enterDataflow(self, ctx):
        self._p(f"dataflow: {self._name(ctx.name())}")
        self._indent += 1

    def exitDataflow(self, ctx):
        self._indent -= 1

    #  producers 

    def enterProducer(self, ctx):
        name = self._name(ctx.name())
        mode = ctx.type_().getText()
        freq = ctx.frequency().frequencyVal().getText()
        self._p(f"producer: {name}  mode={mode}  frequency={freq}")
        self._indent += 1

    def exitProducer(self, ctx):
        self._indent -= 1

    def enterFieldDef(self, ctx):
        self._p(f"  {self._name(ctx.name())} : {ctx.typeName().getText()}")

    #  consumers 

    def enterConsumer(self, ctx):
        name     = self._name(ctx.name())
        mode     = ctx.type_().getText()
        freq     = ctx.frequency().frequencyVal().getText()
        delivery = ctx.delivery().deliveryVal().getText()
        schema   = ""
        if ctx.schema():
            fields = [f"{fd.name().getText()}:{fd.typeName().getText()}"
                      for fd in ctx.schema().fieldDef()]
            schema = f"  expected={{{', '.join(fields)}}}"
        self._p(f"consumer: {name}  mode={mode}  frequency={freq}"
                f"  delivery={delivery}{schema}")

    #  action components 

    def enterFilterComponent(self, ctx):
        self._p(f"filter: {self._name(ctx.name())}")
        self._indent += 1
        self._p(f"predicate: {ctx.expression().getText()}")
        self._indent -= 1

    def enterDeriveComponent(self, ctx):
        self._p(f"derive: {self._name(ctx.name())}")
        self._indent += 1

    def exitDeriveComponent(self, ctx):
        self._indent -= 1

    def enterDeriveExpr(self, ctx):
        self._p(f"  {ctx.expression().getText()}  AS  {self._name(ctx.name())}")

    def enterSelectComponent(self, ctx):
        cols = [e.getText() for e in ctx.selectExpr()]
        self._p(f"select: {self._name(ctx.name())}  columns=[{', '.join(cols)}]")

    def enterWindowComponent(self, ctx):
        name     = self._first_name(ctx)
        duration = ctx.duration.text
        names    = ctx.name()
        time_col = (names[1] if isinstance(names, list) else ctx.timeCol).getText()
        slide    = f"  slide={ctx.slide.text}" if ctx.slide else ""
        self._p(f"window: {name}  duration={duration}  time_col={time_col}{slide}")

    def enterAggregateComponent(self, ctx):
        name      = self._first_name(ctx)
        all_names = ctx.name()
        agg_exprs = ctx.aggExpr()
        agg_outs  = {a.name().getText() for a in agg_exprs}
        group_cols = [n.getText() for n in all_names[1:]
                      if n.getText() not in agg_outs]
        self._p(f"aggregate: {name}")
        self._indent += 1
        if group_cols:
            self._p(f"GROUP BY: {', '.join(group_cols)}")

    def exitAggregateComponent(self, ctx):
        self._indent -= 1

    def enterAggExpr(self, ctx):
        func   = ctx.aggFunc().getText()
        output = self._name(ctx.name())
        inp    = ctx.expression().getText() if ctx.expression() else '*'
        self._p(f"{func}({inp})  AS  {output}")

    def enterJoinComponent(self, ctx):
        self._p(
            f"join: {self._first_name(ctx)}  "
            f"{self._name(ctx.leftInput)} + {self._name(ctx.rightInput)}  "
            f"ON {self._name(ctx.leftKey)}={self._name(ctx.rightKey)}  "
            f"TYPE {ctx.joinType().getText()}"
        )

    def enterMapToStateComponent(self, ctx):
        self._p(
            f"map_to_state: {self._first_name(ctx)}  "
            f"KEY={self._name(ctx.keyCol)}  "
            f"VALUE={self._name(ctx.valueCol)}  "
            f"USING={ctx.stateOperation().getText()}"
        )

    def enterMapToDataComponent(self, ctx):
        names = ctx.name()
        name  = (names[0] if isinstance(names, list) else names).getText()
        self._p(f"map_to_data: {name}  operator={ctx.streamOperator().getText()}")

    #  edges 

    def enterEdge(self, ctx):
        names     = ctx.name()
        from_node = names[0].getText()
        to_node   = names[1].getText()
        schedule  = (f"  schedule={ctx.scheduleProp().STRING().getText()}"
                     if ctx.scheduleProp() else "")
        self._p(f"edge: {from_node}  ->  {to_node}{schedule}")
