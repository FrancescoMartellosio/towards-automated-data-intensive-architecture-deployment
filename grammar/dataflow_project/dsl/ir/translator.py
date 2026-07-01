"""
dataflow/ir/translator.py
--------------------------
Translates the ANTLR parse tree into an adl_pb2.Dataflow proto message.

Uses the Visitor pattern so each visit method returns a constructed proto
message that its caller assembles into the larger structure.

Requires that the parse tree has already passed all semantic checks —
the translator assumes the tree is valid and does not re-validate.

Usage:
    from dataflow.ir.translator import ADLTranslator
    translator = ADLTranslator(symbol_table)
    dataflow_proto = translator.translate(parse_tree)
"""

from __future__ import annotations
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'generated'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'proto', 'generated'))

from DataflowVisitor import DataflowVisitor
import proto.generated.adl_pb2 as adl

from dsl.semantic.symbol_table import SymbolTable, NodeKind


class ADLTranslator(DataflowVisitor):
    """
    Visits the ANTLR parse tree and produces an adl_pb2.Dataflow proto.
    The symbol table provides inferred schemas and node metadata.
    """

    def __init__(self, table: SymbolTable):
        self.table = table

    def translate(self, tree) -> adl.Dataflow:
        """Entry point. Returns the fully constructed Dataflow proto."""
        return self.visit(tree)

    #  dataflow 

    def visitDataflow(self, ctx) -> adl.Dataflow:
        dataflow = adl.Dataflow()
        dataflow.name = ctx.name().getText()

        # visit producers first (they come first in topological order)
        for prod_ctx in ctx.producer():
            node = adl.Node()
            node.id = prod_ctx.name().getText()
            node.producer.CopyFrom(self.visitProducer(prod_ctx))
            dataflow.nodes.append(node)

        # visit action components in declaration order
        # (parser emits them in declaration order, which the semantic checker
        #  has already verified is topologically consistent via edge declarations)
        for action_ctx in ctx.actionComponent():
            node = adl.Node()
            step = self.visitActionComponent(action_ctx)
            node.id = step.id
            node.step.CopyFrom(step)
            dataflow.nodes.append(node)

        # visit consumers last
        for cons_ctx in ctx.consumer():
            node = adl.Node()
            node.id = cons_ctx.name().getText()
            node.consumer.CopyFrom(self.visitConsumer(cons_ctx))
            dataflow.nodes.append(node)

        # visit edges
        for edge_ctx in ctx.edge():
            dataflow.edges.append(self.visitEdge(edge_ctx))

        return dataflow

    #  producer 

    def visitProducer(self, ctx) -> adl.Producer:
        producer = adl.Producer()
        producer.name      = ctx.name().getText()
        producer.mode      = _pipeline_mode(ctx.type_().getText())
        producer.frequency = _frequency(ctx.frequency().frequencyVal().getText())
        for fd in ctx.schema().fieldDef():
            field_def = adl.FieldDef()
            field_def.name = fd.name().getText()
            field_def.type = _field_type(fd.typeName().getText())
            producer.schema.append(field_def)
        return producer

    #  consumer 

    def visitConsumer(self, ctx) -> adl.Consumer:
        consumer = adl.Consumer()
        consumer.name      = ctx.name().getText()
        consumer.mode      = _pipeline_mode(ctx.type_().getText())
        consumer.frequency = _frequency(ctx.frequency().frequencyVal().getText())
        consumer.delivery  = _delivery(ctx.delivery().deliveryVal().getText())
        if ctx.schema():
            for fd in ctx.schema().fieldDef():
                field_def = adl.FieldDef()
                field_def.name = fd.name().getText()
                field_def.type = _field_type(fd.typeName().getText())
                consumer.schema.append(field_def)
        return consumer

    #  action components 

    def visitActionComponent(self, ctx) -> adl.Step:
        """Dispatch to the correct visit method based on which child is present."""
        if ctx.filterComponent():
            return self.visitFilterComponent(ctx.filterComponent())
        if ctx.deriveComponent():
            return self.visitDeriveComponent(ctx.deriveComponent())
        if ctx.selectComponent():
            return self.visitSelectComponent(ctx.selectComponent())
        if ctx.windowComponent():
            return self.visitWindowComponent(ctx.windowComponent())
        if ctx.aggregateComponent():
            return self.visitAggregateComponent(ctx.aggregateComponent())
        if ctx.joinComponent():
            return self.visitJoinComponent(ctx.joinComponent())
        if ctx.mapToStateComponent():
            return self.visitMapToStateComponent(ctx.mapToStateComponent())
        if ctx.mapToDataComponent():
            return self.visitMapToDataComponent(ctx.mapToDataComponent())
        raise ValueError(f"Unknown action component: {ctx.getText()}")

    def visitFilterComponent(self, ctx) -> adl.Step:
        step = adl.Step()
        step.id = ctx.name().getText()
        step.filter.predicate.CopyFrom(self.visitExpression(ctx.expression()))
        return step

    def visitDeriveComponent(self, ctx) -> adl.Step:
        step = adl.Step()
        step.id = ctx.name().getText()
        for de in ctx.deriveExpr():
            derive_expr = adl.DeriveExpr()
            derive_expr.output_column = de.name().getText()
            derive_expr.transform.CopyFrom(self.visitExpression(de.expression()))
            step.derive.expressions.append(derive_expr)
        return step

    def visitSelectComponent(self, ctx) -> adl.Step:
        step = adl.Step()
        step.id = ctx.name().getText()
        for se in ctx.selectExpr():
            text = se.getText()
            if text != '*':
                step.select.columns.append(text)
            # empty columns list = SELECT * semantics
        return step

    def visitWindowComponent(self, ctx) -> adl.Step:
        step = adl.Step()
        names    = ctx.name()
        step.id  = (names[0] if isinstance(names, list) else names).getText()
        step.window.duration    = ctx.duration.text
        time_col = (names[1] if isinstance(names, list) else ctx.timeCol).getText()
        step.window.time_column = time_col
        if ctx.slide:
            step.window.slide = ctx.slide.text
        return step

    def visitAggregateComponent(self, ctx) -> adl.Step:
        step      = adl.Step()
        all_names = ctx.name()
        step.id   = all_names[0].getText()
        agg_exprs = ctx.aggExpr()
        agg_out_names = {a.name().getText() for a in agg_exprs}

        # group by: all names after [0] that are not agg output names
        for n in all_names[1:]:
            if n.getText() not in agg_out_names:
                step.aggregate.group_by.append(n.getText())

        for ae in agg_exprs:
            agg_expr = adl.AggExpr()
            agg_expr.output_name = ae.name().getText()
            agg_expr.function    = _agg_func(ae.aggFunc().getText())
            if ae.expression():
                agg_expr.input.CopyFrom(self.visitExpression(ae.expression()))
            # if no expression, it's COUNT(*) — input left as default (empty)
            step.aggregate.aggs.append(agg_expr)

        return step

    def visitJoinComponent(self, ctx) -> adl.Step:
        step = adl.Step()
        step.id = ctx.name()[0].getText()
        step.join.left_key  = ctx.leftKey.getText()
        step.join.right_key = ctx.rightKey.getText()
        step.join.join_type = _join_type(ctx.joinType().getText())
        return step

    def visitMapToStateComponent(self, ctx) -> adl.Step:
        step = adl.Step()
        names    = ctx.name()
        step.id  = (names[0] if isinstance(names, list) else names).getText()
        step.map_to_state.key_column   = ctx.keyCol.getText()
        step.map_to_state.value_column = ctx.valueCol.getText()
        step.map_to_state.operation    = _state_operation(
            ctx.stateOperation().getText()
        )
        return step

    def visitMapToDataComponent(self, ctx) -> adl.Step:
        step  = adl.Step()
        names = ctx.name()
        step.id = (names[0] if isinstance(names, list) else names).getText()
        step.map_to_data.operator = _stream_operator(
            ctx.streamOperator().getText()
        )
        return step

    #  edges  

    def visitEdge(self, ctx) -> adl.Edge:
        edge = adl.Edge()
        names          = ctx.name()
        edge.from_node = names[0].getText()
        edge.to_node   = names[1].getText()
        if ctx.scheduleProp():
            # strip surrounding quotes from STRING token
            raw = ctx.scheduleProp().STRING().getText()
            edge.schedule = raw.strip('"\'')
        return edge

    #  expressions 

    def visitExpression(self, ctx) -> adl.Expression:
        """Dispatch to the right expression builder based on rule type."""
        rule = type(ctx).__name__

        if rule == 'AndExprContext':
            return self._logical(adl.LogicalOperator.AND,
                                  [ctx.expression(0), ctx.expression(1)])

        if rule == 'OrExprContext':
            return self._logical(adl.LogicalOperator.OR,
                                  [ctx.expression(0), ctx.expression(1)])

        if rule == 'NotExprContext':
            return self._logical(adl.LogicalOperator.NOT,
                                  [ctx.expression(0)])

        if rule == 'CompExprContext':
            expr = adl.Expression()
            expr.comparison.left.CopyFrom(self.visitExpression(ctx.expression(0)))
            expr.comparison.operator = _compare_op(ctx.compOp().getText())
            expr.comparison.right.CopyFrom(self.visitExpression(ctx.expression(1)))
            return expr

        if rule == 'ArithExprContext':
            expr = adl.Expression()
            expr.arithmetic.left.CopyFrom(self.visitExpression(ctx.expression(0)))
            expr.arithmetic.operator = _arith_op(ctx.arithOp().getText())
            expr.arithmetic.right.CopyFrom(self.visitExpression(ctx.expression(1)))
            return expr

        if rule == 'BetweenExprContext':
            expr = adl.Expression()
            exprs = ctx.expression()
            expr.between.value.CopyFrom(self.visitExpression(exprs[0]))
            expr.between.lower.CopyFrom(self.visitExpression(exprs[1]))
            expr.between.upper.CopyFrom(self.visitExpression(exprs[2]))
            return expr

        if rule == 'IsNullExprContext':
            expr = adl.Expression()
            expr.is_null.operand.CopyFrom(self.visitExpression(ctx.expression()))
            expr.is_null.negated = False
            return expr

        if rule == 'IsNotNullExprContext':
            expr = adl.Expression()
            expr.is_null.operand.CopyFrom(self.visitExpression(ctx.expression()))
            expr.is_null.negated = True
            return expr

        if rule == 'SimpleCaseExprContext':
            return self._simple_case(ctx)

        if rule == 'SearchedCaseExprContext':
            return self._searched_case(ctx)

        if rule == 'FuncExprContext':
            return self._builtin_func(ctx.builtinFunc())

        if rule == 'ColRefContext':
            expr = adl.Expression()
            expr.column_ref.name = ctx.name().getText()
            return expr

        if rule == 'ParenExprContext':
            return self.visitExpression(ctx.expression())

        # literals
        if rule == 'LitExprContext':
            return self._literal(ctx.literal())

        if rule == 'NumLitContext':
            return self._literal(ctx)

        if rule == 'StrLitContext':
            return self._literal(ctx)

        if rule == 'TrueLitContext':
            return self._literal(ctx)

        if rule == 'FalseLitContext':
            return self._literal(ctx)

        raise ValueError(f"Unknown expression rule: {rule} — {ctx.getText()}")

    #  expression helpers 

    def _logical(self, operator, expr_ctxs) -> adl.Expression:
        expr = adl.Expression()
        expr.logical.operator = operator
        for e in expr_ctxs:
            operand = adl.Expression()
            operand.CopyFrom(self.visitExpression(e))
            expr.logical.operands.append(operand)
        return expr

    def _literal(self, ctx) -> adl.Expression:
        expr = adl.Expression()
        rule = type(ctx).__name__
        text = ctx.getText()

        if rule == 'NumLitContext':
            if '.' in text:
                expr.literal.double_val = float(text)
            else:
                expr.literal.int_val = int(text)
            return expr

        if rule == 'StrLitContext':
            expr.literal.string_val = text.strip('"\'')
            return expr

        if rule == 'TrueLitContext':
            expr.literal.bool_val = True
            return expr

        if rule == 'FalseLitContext':
            expr.literal.bool_val = False
            return expr

        # fallback: literal() rule wrapping one of the above
        if hasattr(ctx, 'NUMBER') and ctx.NUMBER():
            t = ctx.NUMBER().getText()
            if '.' in t:
                expr.literal.double_val = float(t)
            else:
                expr.literal.int_val = int(t)
            return expr

        if hasattr(ctx, 'STRING') and ctx.STRING():
            expr.literal.string_val = ctx.STRING().getText().strip('"\'')
            return expr

        if hasattr(ctx, 'TRUE') and ctx.TRUE():
            expr.literal.bool_val = True
            return expr

        if hasattr(ctx, 'FALSE') and ctx.FALSE():
            expr.literal.bool_val = False
            return expr

        raise ValueError(f"Unknown literal: {rule} — {text}")

    def _simple_case(self, ctx) -> adl.Expression:
        # layout: [subject, when1, then1, when2, then2, ..., else?]
        exprs = ctx.expression()
        expr  = adl.Expression()
        expr.case_expr.subject.CopyFrom(self.visitExpression(exprs[0]))

        i = 1
        while i + 1 < len(exprs):
            when_clause = adl.WhenClause()
            when_clause.condition.CopyFrom(self.visitExpression(exprs[i]))
            when_clause.result.CopyFrom(self.visitExpression(exprs[i + 1]))
            expr.case_expr.whens.append(when_clause)
            i += 2

        # ELSE is present when one expression remains after pairs
        if i < len(exprs):
            expr.case_expr.else_expr.CopyFrom(self.visitExpression(exprs[i]))

        return expr

    def _searched_case(self, ctx) -> adl.Expression:
        # layout: [when1, then1, when2, then2, ..., else?]
        exprs = ctx.expression()
        expr  = adl.Expression()
        # no subject — case_expr.subject left as default (empty)

        i = 0
        while i + 1 < len(exprs):
            when_clause = adl.WhenClause()
            when_clause.condition.CopyFrom(self.visitExpression(exprs[i]))
            when_clause.result.CopyFrom(self.visitExpression(exprs[i + 1]))
            expr.case_expr.whens.append(when_clause)
            i += 2

        if i < len(exprs):
            expr.case_expr.else_expr.CopyFrom(self.visitExpression(exprs[i]))

        return expr

    def _builtin_func(self, ctx) -> adl.Expression:
        expr = adl.Expression()
        # determine function name from which child terminal is present
        text = ctx.getText()
        func_name = _builtin_name(text)
        expr.function.name = func_name
        if hasattr(ctx, 'expression'):
            child_exprs = ctx.expression()
            if not isinstance(child_exprs, list):
                child_exprs = [child_exprs]
            for ce in child_exprs:
                arg = adl.Expression()
                arg.CopyFrom(self.visitExpression(ce))
                expr.function.args.append(arg)
        # CAST also has a typeName arg — add it as a special string literal
        if hasattr(ctx, 'typeName') and ctx.typeName():
            type_arg = adl.Expression()
            type_arg.literal.string_val = ctx.typeName().getText()
            expr.function.args.append(type_arg)
        return expr


#  enum converters  

def _pipeline_mode(text: str) -> int:
    return adl.PipelineMode.Value(text)   # 'DATA' or 'STATE'

def _frequency(text: str) -> int:
    return adl.FrequencyVal.Value(text.upper())

def _delivery(text: str) -> int:
    mapping = {
        'at_most_once':  adl.AT_MOST_ONCE,
        'at_least_once': adl.AT_LEAST_ONCE,
        'exactly_once':  adl.EXACTLY_ONCE,
    }
    return mapping[text]

def _field_type(text: str) -> int:
    mapping = {
        'DOUBLE':      adl.DOUBLE,
        'LONG':        adl.LONG,
        'STRING_TYPE': adl.STRING,
        'BOOLEAN':     adl.BOOLEAN,
        'TIMESTAMP':   adl.TIMESTAMP,
    }
    return mapping.get(text, adl.FIELD_TYPE_UNSPECIFIED)

def _agg_func(text: str) -> int:
    return adl.AggFunc.Value(text)   # 'SUM', 'COUNT', etc. match exactly

def _join_type(text: str) -> int:
    return adl.JoinType.Value(text)  # 'INNER', 'LEFT', etc. match exactly

def _state_operation(text: str) -> int:
    return adl.StateOperation.Value(text)  # 'REPLACE', 'INCREMENT', etc.

def _stream_operator(text: str) -> int:
    return adl.StreamOperator.Value(text)  # 'ISTREAM', 'DSTREAM', 'RSTREAM'

def _compare_op(text: str) -> int:
    mapping = {
        '=':  adl.EQ,
        '!=': adl.NEQ,
        '>':  adl.GT,
        '<':  adl.LT,
        '>=': adl.GTE,
        '<=': adl.LTE,
    }
    return mapping[text]

def _arith_op(text: str) -> int:
    mapping = {
        '+': adl.ADD,
        '-': adl.SUBTRACT,
        '*': adl.MULTIPLY,
        '/': adl.DIVIDE,
    }
    return mapping[text]

def _builtin_name(text: str) -> str:
    """Extract the function name from the full getText() of a builtinFunc context."""
    for name in ('UPPER', 'LOWER', 'ROUND', 'ABS', 'FLOOR', 'CEIL',
                 'CAST', 'LENGTH', 'SUBSTRING', 'TO_TIMESTAMP',
                 'YEAR', 'MONTH', 'DAY', 'HOUR'):
        if text.startswith(name):
            return name
    return text.split('(')[0]