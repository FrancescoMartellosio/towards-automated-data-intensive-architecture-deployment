"""

walks the parse tree and builds the SymbolTable

collects all declared nodes (producers, consumers, action components) 
and edges. 

checks for duplicate declarations
"""

from __future__ import annotations
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'generated'))

from DataflowListener import DataflowListener
from dsl.semantic.symbol_table import (
    FieldType, Schema, NodeKind, PipelineMode,
    NodeDescriptor, SymbolTable,
)


class SymbolTableCollector(DataflowListener):
    """
    fill the Symbol Table by listening to parse tree events.
    """

    def __init__(self):
        self.table   = SymbolTable()
        self._errors: list[str] = []

    def errors(self) -> list[str]:
        return list(self._errors)

    def _err(self, line: int, msg: str) -> None:
        self._errors.append(f"  line {line}: {msg}")

    def _collect_schema(self, schema_ctx) -> Schema:
        columns = {}
        for fd in schema_ctx.fieldDef():
            columns[fd.name().getText()] = FieldType.from_grammar(
                fd.typeName().getText()
            )
        return Schema(columns=columns)

    def _first_name(self, ctx) -> str:
        names = ctx.name()
        if isinstance(names, list):
            return names[0].getText()
        return names.getText()

    def _declare(self, name: str, kind: NodeKind, ctx,
                 mode=None, schema=None) -> None:
        desc = NodeDescriptor(name=name, kind=kind, ctx=ctx,
                              mode=mode, schema=schema)
        err = self.table.declare(desc)
        if err:
            self._err(ctx.start.line, err)

    #producers:
    def enterProducer(self, ctx):
        name   = ctx.name().getText()
        mode   = PipelineMode.from_grammar(ctx.type_().getText())
        schema = self._collect_schema(ctx.schema())
        self._declare(name, NodeKind.PRODUCER, ctx, mode=mode, schema=schema)

    #consumer:
    def enterConsumer(self, ctx):
        name   = ctx.name().getText()
        mode   = PipelineMode.from_grammar(ctx.type_().getText())
        # schema is optional on consumers
        schema = self._collect_schema(ctx.schema()) if ctx.schema() else None
        self._declare(name, NodeKind.CONSUMER, ctx, mode=mode, schema=schema)

    #components:
    def enterFilterComponent(self, ctx):
        self._declare(ctx.name().getText(), NodeKind.FILTER, ctx)

    def enterDeriveComponent(self, ctx):
        self._declare(ctx.name().getText(), NodeKind.DERIVE, ctx)

    def enterSelectComponent(self, ctx):
        self._declare(ctx.name().getText(), NodeKind.SELECT, ctx)

    def enterWindowComponent(self, ctx):
        self._declare(self._first_name(ctx), NodeKind.WINDOW, ctx)

    def enterAggregateComponent(self, ctx):
        self._declare(self._first_name(ctx), NodeKind.AGGREGATE, ctx)

    def enterJoinComponent(self, ctx):
        self._declare(self._first_name(ctx), NodeKind.JOIN, ctx)

    def enterMapToStateComponent(self, ctx):
        self._declare(self._first_name(ctx), NodeKind.MAP_TO_STATE, ctx)

    def enterMapToDataComponent(self, ctx):
        self._declare(self._first_name(ctx), NodeKind.MAP_TO_DATA, ctx)

    #edges:
    def enterEdge(self, ctx):
        names     = ctx.name()
        from_node = names[0].getText()
        to_node   = names[1].getText()
        schedule  = (ctx.scheduleProp().STRING().getText()
                     if ctx.scheduleProp() else None)
        self.table.add_edge(from_node, to_node, schedule)
