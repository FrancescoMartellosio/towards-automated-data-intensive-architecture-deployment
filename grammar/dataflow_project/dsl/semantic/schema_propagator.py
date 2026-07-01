"""
schema_propagator.py
--------------------
Phase 4 of semantic analysis: walks nodes in topological order, infers the
output schema and pipeline mode of each node, type-checks expressions, and
enforces all mode and schedule rules.

━━━ Schema transformations ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  filter       → schema unchanged,                          mode unchanged
  derive       → schema grows (adds / overwrites columns),  mode unchanged
  select       → schema narrows (keeps only named cols),    mode unchanged
  window       → schema unchanged,                          mode must be DATA
  aggregate    → schema collapses to GROUP BY keys + agg outputs, mode unchanged
  map_to_state → schema collapses to {key_col, value_col},  mode → STATE
  map_to_data  → schema passes through,                     mode → DATA
  join         → schema merges left + right (join key deduplicated), see below

━━━ Pipeline mode rules ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Each edge carries DATA or STATE, determined by its source node's output mode.
  Producers declare their own mode. Action components infer theirs from inputs.

  Consumer:     a DATA consumer may only receive DATA; STATE consumer only STATE.
  window:       requires DATA input (operates on event-time streams).
  map_to_state: requires DATA input (materialises a stream into keyed state).
  map_to_data:  requires STATE input (emits state entries as a stream).

━━━ Join rules ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Input name validation:
    The join body names the left and right upstream nodes explicitly:
      join J { LeftNode + RightNode ON lk = rk TYPE INNER }
    Both names must match actual upstream edge sources. Left/right schemas and
    modes are resolved by declared name, not by edge-declaration order.

  Output mode by input combination:
    DATA  + DATA  → DATA   (stream-stream join)
    DATA  + STATE → DATA   (enrichment join; DATA side drives execution)
    STATE + STATE → STATE  (batch join; both inputs scheduled)

  Join type constraints:
    FULL / FULL_OUTER — both inputs must be STATE (fully materialised).
    INNER / LEFT / LEFT_SEMI — valid for any input mode combination.

━━━ Schedule rules ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  A schedule [SCHEDULE: "<cron>"] on an edge declares its trigger cadence.

  Rule 1 — map_to_data stream type determines schedule obligation:
    map_to_data(RSTREAM) → any   schedule required on outgoing edge
                                 (periodic: state is polled on a cadence)
    map_to_data(ISTREAM) → any   no schedule on outgoing edge
                                 (event-driven: fires on each state change)

  Edges between action components carrying STATE do NOT require a schedule.

  Additional rule — STATE+STATE join:
    If both input edges carry a schedule, they must be the same schedule.
    The join fires once per trigger and must see a consistent snapshot.

━━━ map_to_state operation type constraints ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  INCREMENT, DECREMENT, MAXIMUM, MINIMUM — value column must be numeric
    (DOUBLE or LONG).
  REPLACE, COLLECT — value column may be any type.

━━━ Window slide constraint ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  If SLIDE is declared it must be ≤ the window duration. Duration strings are
  parsed on a best-effort basis (e.g. "1 hour", "30 minutes", "1 day").
"""

from __future__ import annotations
from collections import defaultdict
from typing import Optional

from dsl.semantic.symbol_table import (
    FieldType, Schema, NodeKind, PipelineMode,
    NodeDescriptor, SymbolTable,
)
from dsl.semantic.graph_checker import topological_order


def propagate_and_check(table: SymbolTable) -> tuple[list[str], list[str]]:
    """
    Propagate schemas through the DAG and type-check each node
    Also validates consumer declared schemas if present
    """
    errors   = []
    warnings = []

    # output schema and mode per node name
    schemas: dict[str, Schema]       = {}
    modes:   dict[str, PipelineMode] = {}

    # incoming edges per node
    incoming: dict[str, list[str]] = defaultdict(list)
    for from_node, to_node, _ in table.edges:
        incoming[to_node].append(from_node)

    for node_name in topological_order(table):
        node = table.get(node_name)
        if node is None:
            continue

        if node.kind == NodeKind.PRODUCER:
            schemas[node_name] = node.schema
            modes[node_name]   = node.mode
            continue

        if node.kind == NodeKind.CONSUMER:
            errs, warns = _check_consumer(node, incoming, schemas, modes)
            errors.extend(errs)
            warnings.extend(warns)
            continue

        upstream_names = incoming[node_name]
        input_schemas  = [schemas[u] for u in upstream_names if u in schemas]
        input_modes    = [modes[u]   for u in upstream_names if u in modes]

        if not input_schemas:
            continue

        result, errs = _process_node(
            node, input_schemas[0], input_modes[0] if input_modes else PipelineMode.DATA,
            input_schemas, input_modes, table, upstream_names
        )
        errors.extend(errs)

        if result is not None:
            out_schema, out_mode = result
            schemas[node_name]   = out_schema
            modes[node_name]     = out_mode
            node.inferred_schema = out_schema
            node.inferred_mode   = out_mode

    # Rule 1: STATE arriving at a consumer must have a schedule.
    # Rule 2: map_to_data stream type constrains whether the outgoing edge
    #         may or must carry a schedule.
    for from_node, to_node, schedule in table.edges:
        dest        = table.get(to_node)
        source_node = table.get(from_node)
        source_mode = modes.get(from_node)

        if source_node is not None and source_node.kind == NodeKind.MAP_TO_DATA:
            stream_op = source_node.ctx.streamOperator().getText()
            if stream_op == 'ISTREAM' and schedule:
                errors.append(
                    f"  edge '{from_node} -> {to_node}': '{from_node}' uses ISTREAM (event-driven) "
                    f"— its outgoing edge must be continuous, not scheduled"
                )
            elif stream_op == 'RSTREAM' and not schedule:
                errors.append(
                    f"  edge '{from_node} -> {to_node}': '{from_node}' uses RSTREAM (periodic) "
                    f"— its outgoing edge must have a schedule [SCHEDULE: \"<cron>\"]"
                )

    # STATE+STATE join: if both input edges carry schedules they must match.
    for node_name, node in table.nodes.items():
        if node.kind != NodeKind.JOIN:
            continue
        input_modes_for_join = [modes.get(u) for u in incoming[node_name] if modes.get(u) is not None]
        if not input_modes_for_join:
            continue
        if all(m == PipelineMode.STATE for m in input_modes_for_join):
            schedules = [s for _, t, s in table.edges if t == node_name]
            unique_schedules = set(s for s in schedules if s)
            if len(unique_schedules) > 1:
                errors.append(
                    f"  join '{node_name}' has STATE+STATE inputs with mismatched schedules "
                    f"{sorted(unique_schedules)} — both input edges must use the same schedule"
                )

    return errors, warnings


def _check_consumer(node: NodeDescriptor,
                    incoming: dict[str, list[str]],
                    schemas:  dict[str, Schema],
                    modes:    dict[str, PipelineMode]) -> tuple[list[str], list[str]]:
    errors   = []
    warnings = []

    upstream_names = incoming[node.name]
    if not upstream_names:
        return errors, warnings

    arriving      = schemas.get(upstream_names[0])
    arriving_mode = modes.get(upstream_names[0])

    # check arriving mode matches consumer's declared mode
    if node.mode is not None and arriving_mode is not None:
        if arriving_mode != node.mode:
            errors.append(
                f"  [{node.name}] is a {node.mode} consumer but receives "
                f"a {arriving_mode} flow — consumers must receive the matching mode"
            )

    if arriving is None:
        return errors, warnings

    # no declared schema → nothing to validate
    if node.schema is None:
        return errors, warnings

    # check every declared column exists with correct type
    for col_name, declared_type in node.schema.columns.items():
        if not arriving.has(col_name):
            errors.append(
                f"  [{node.name}] expects column '{col_name}: {declared_type}' "
                f"but it is not present in the arriving schema {arriving}"
            )
        else:
            arriving_type = arriving.get_type(col_name)
            if arriving_type != declared_type:
                errors.append(
                    f"  [{node.name}] expects '{col_name}' to be "
                    f"{declared_type} but arriving type is {arriving_type}"
                )

    # warn about extra columns not declared in consumer schema
    for col_name in arriving.columns:
        if not node.schema.has(col_name):
            warnings.append(
                f"  [{node.name}] arriving column '{col_name}' is not in "
                f"the consumer schema — consider adding a select upstream"
            )

    return errors, warnings



def _process_node(
    node:           NodeDescriptor,
    input_schema:   Schema,
    input_mode:     PipelineMode,
    all_schemas:    list[Schema],
    all_modes:      list[PipelineMode],
    table:          SymbolTable,
    upstream_names: list[str] = None,
) -> tuple[Optional[tuple[Schema, PipelineMode]], list[str]]:

    ctx    = node.ctx
    errors = []
    if node.kind == NodeKind.FILTER:
        errors.extend(_check_expr(ctx.expression(), input_schema, node.name))
        return (input_schema, input_mode), errors

    if node.kind == NodeKind.DERIVE:
        out = Schema(columns=dict(input_schema.columns))
        for de in ctx.deriveExpr():
            col  = de.name().getText()
            t    = _infer_type(de.expression(), input_schema)
            errors.extend(_check_expr(de.expression(), input_schema, node.name))
            out  = out.add(col, t)
        return (out, input_mode), errors

    if node.kind == NodeKind.SELECT:
        kept = []
        for se in ctx.selectExpr():
            text = se.getText()
            if text == '*':
                return (input_schema, input_mode), errors
            if not input_schema.has(text):
                errors.append(
                    f"  [{node.name}] select references column '{text}' "
                    f"which does not exist in input schema {input_schema}"
                )
            else:
                kept.append(text)
        return (input_schema.keep_only(kept), input_mode), errors

    if node.kind == NodeKind.WINDOW:
        if input_mode == PipelineMode.STATE:
            errors.append(
                f"  [{node.name}] window requires DATA mode input but received STATE"
            )
        names    = ctx.name()
        time_col = (names[1] if isinstance(names, list) else ctx.timeCol).getText()
        if not input_schema.has(time_col):
            errors.append(
                f"  [{node.name}] time column '{time_col}' does not exist "
                f"in input schema {input_schema}"
            )
        elif input_schema.get_type(time_col) != FieldType.TIMESTAMP:
            errors.append(
                f"  [{node.name}] time column '{time_col}' must be TIMESTAMP "
                f"but is {input_schema.get_type(time_col)}"
            )
        if ctx.slide:
            duration_secs = _parse_duration_seconds(ctx.duration.text)
            slide_secs    = _parse_duration_seconds(ctx.slide.text)
            if duration_secs is not None and slide_secs is not None:
                if slide_secs > duration_secs:
                    errors.append(
                        f"  [{node.name}] slide {ctx.slide.text} is larger than "
                        f"window duration {ctx.duration.text} — slide must be ≤ duration"
                    )
        return (input_schema, input_mode), errors

    if node.kind == NodeKind.AGGREGATE:
        all_names     = ctx.name()
        agg_exprs     = ctx.aggExpr()
        agg_out_names = {a.name().getText() for a in agg_exprs}
        group_cols    = [n.getText() for n in all_names[1:]
                         if n.getText() not in agg_out_names]

        out_columns = {}

        for col in group_cols:
            if not input_schema.has(col):
                errors.append(
                    f"  [{node.name}] GROUP BY column '{col}' does not exist "
                    f"in input schema {input_schema}"
                )
            else:
                out_columns[col] = input_schema.get_type(col)

        for ae in agg_exprs:
            func   = ae.aggFunc().getText()
            output = ae.name().getText()
            if ae.expression():
                errors.extend(_check_expr(ae.expression(), input_schema, node.name))
                if func in ('SUM', 'AVG', 'STDDEV', 'VARIANCE'):
                    t = _infer_type(ae.expression(), input_schema)
                    if not t.is_numeric():
                        errors.append(
                            f"  [{node.name}] {func}() requires numeric input "
                            f"but got {t}"
                        )
            out_columns[output] = _agg_output_type(func)

        return (Schema(columns=out_columns), input_mode), errors

    if node.kind == NodeKind.JOIN:
        if len(all_schemas) < 2:
            errors.append(
                f"  [{node.name}] join requires 2 inputs but found {len(all_schemas)}"
            )
            return None, errors

        left_name  = ctx.leftInput.getText()
        right_name = ctx.rightInput.getText()

        # validate declared input names against actual upstream edges
        name_to_schema = dict(zip(upstream_names or [], all_schemas))
        name_to_mode   = dict(zip(upstream_names or [], all_modes))
        name_errors = False
        for declared in (left_name, right_name):
            if declared not in name_to_schema:
                errors.append(
                    f"  [{node.name}] declared input '{declared}' has no incoming edge "
                    f"— upstream nodes are: {', '.join(upstream_names or [])}"
                )
                name_errors = True
        if name_errors:
            return None, errors

        # assign left/right by declared name, not by edge-declaration order
        left_s     = name_to_schema[left_name]
        right_s    = name_to_schema[right_name]
        left_mode  = name_to_mode.get(left_name,  PipelineMode.DATA)
        right_mode = name_to_mode.get(right_name, PipelineMode.DATA)
        left_key   = ctx.leftKey.getText()
        right_key  = ctx.rightKey.getText()

        # FULL / FULL_OUTER require both inputs to be fully materialised (STATE)
        join_type = ctx.joinType().getText()
        if join_type in ('FULL', 'FULL_OUTER'):
            if left_mode != PipelineMode.STATE or right_mode != PipelineMode.STATE:
                errors.append(
                    f"  [{node.name}] {join_type} join requires both inputs to be STATE "
                    f"but '{left_name}' is {left_mode} and '{right_name}' is {right_mode}"
                )

        if not left_s.has(left_key):
            errors.append(
                f"  [{node.name}] left join key '{left_key}' not in "
                f"left schema {left_s}"
            )
        if not right_s.has(right_key):
            errors.append(
                f"  [{node.name}] right join key '{right_key}' not in "
                f"right schema {right_s}"
            )
        if left_s.has(left_key) and right_s.has(right_key):
            lt, rt = left_s.get_type(left_key), right_s.get_type(right_key)
            if lt != rt:
                errors.append(
                    f"  [{node.name}] join key type mismatch: "
                    f"'{left_key}' is {lt} but '{right_key}' is {rt}"
                )

        out_mode = (PipelineMode.DATA
                    if PipelineMode.DATA in (left_mode, right_mode)
                    else PipelineMode.STATE)
        return (left_s.merge(right_s, dedup_key=right_key), out_mode), errors

    if node.kind == NodeKind.MAP_TO_STATE:
        if input_mode == PipelineMode.STATE:
            errors.append(
                f"  [{node.name}] map_to_state requires DATA input but received STATE"
            )
        key_col   = ctx.keyCol.getText()
        value_col = ctx.valueCol.getText()
        state_op  = ctx.stateOperation().getText()

        out_columns = {}
        for col in (key_col, value_col):
            if not input_schema.has(col):
                errors.append(
                    f"  [{node.name}] column '{col}' does not exist "
                    f"in input schema {input_schema}"
                )
            else:
                out_columns[col] = input_schema.get_type(col)

        _NUMERIC_OPS = {'INCREMENT', 'DECREMENT', 'MAXIMUM', 'MINIMUM'}
        if state_op in _NUMERIC_OPS and input_schema.has(value_col):
            value_type = input_schema.get_type(value_col)
            if not value_type.is_numeric():
                errors.append(
                    f"  [{node.name}] {state_op} requires a numeric value column "
                    f"but '{value_col}' is {value_type}"
                )

        return (Schema(columns=out_columns), PipelineMode.STATE), errors

    if node.kind == NodeKind.MAP_TO_DATA:
        if input_mode == PipelineMode.DATA:
            errors.append(
                f"  [{node.name}] map_to_data requires STATE input but received DATA"
            )
        return (input_schema, PipelineMode.DATA), errors

    return (input_schema, input_mode), errors



def _parse_duration_seconds(s: str) -> Optional[int]:
    """
    Parse a quoted duration string ("1 hour", "30 minutes") into seconds.
    Returns None if the format is not recognised
    """
    s = s.strip().strip('"\'').lower()
    parts = s.split()
    if len(parts) != 2:
        return None
    try:
        n = float(parts[0])
    except ValueError:
        return None
    unit_map = {
        'second': 1,     'seconds': 1,
        'minute': 60,    'minutes': 60,
        'hour':   3600,  'hours':   3600,
        'day':    86400, 'days':    86400,
    }
    mult = unit_map.get(parts[1])
    return int(n * mult) if mult is not None else None


def _infer_type(expr_ctx, schema: Schema) -> FieldType:
    rule = type(expr_ctx).__name__

    if rule == 'ColRefContext':
        return schema.get_type(expr_ctx.name().getText()) or FieldType.UNKNOWN

    if rule == 'NumLitContext':
        return FieldType.DOUBLE if '.' in expr_ctx.getText() else FieldType.LONG

    if rule == 'StrLitContext':
        return FieldType.STRING

    if rule in ('TrueLitContext', 'FalseLitContext'):
        return FieldType.BOOLEAN

    if rule == 'ArithExprContext':
        l = _infer_type(expr_ctx.expression(0), schema)
        r = _infer_type(expr_ctx.expression(1), schema)
        if l == FieldType.DOUBLE or r == FieldType.DOUBLE:
            return FieldType.DOUBLE
        if l == FieldType.LONG and r == FieldType.LONG:
            return FieldType.LONG
        return FieldType.UNKNOWN

    if rule in ('AndExprContext', 'OrExprContext', 'NotExprContext',
                'CompExprContext', 'IsNullExprContext', 'IsNotNullExprContext',
                'BetweenExprContext'):
        return FieldType.BOOLEAN

    if rule == 'SimpleCaseExprContext':
        exprs = expr_ctx.expression()
        if len(exprs) >= 3:
            return _infer_type(exprs[2], schema)
        return FieldType.UNKNOWN

    if rule == 'SearchedCaseExprContext':
        exprs = expr_ctx.expression()
        if len(exprs) >= 2:
            return _infer_type(exprs[1], schema)
        return FieldType.UNKNOWN

    if rule == 'ParenExprContext':
        return _infer_type(expr_ctx.expression(), schema)

    if rule == 'FuncExprContext' and expr_ctx.builtinFunc():
        return _infer_builtin_type(expr_ctx.builtinFunc(), schema)

    return FieldType.UNKNOWN


def _infer_builtin_type(func_ctx, schema: Schema) -> FieldType:
    text = func_ctx.getText()
    if any(text.startswith(f) for f in ('UPPER', 'LOWER', 'SUBSTRING', 'CONCAT')):
        return FieldType.STRING
    if any(text.startswith(f) for f in ('ROUND', 'ABS', 'FLOOR', 'CEIL')):
        return FieldType.DOUBLE
    if any(text.startswith(f) for f in ('LENGTH', 'YEAR', 'MONTH', 'DAY', 'HOUR')):
        return FieldType.LONG
    if text.startswith('TO_TIMESTAMP'):
        return FieldType.TIMESTAMP
    if text.startswith('CAST') and func_ctx.typeName():
        return FieldType.from_grammar(func_ctx.typeName().getText())
    return FieldType.UNKNOWN


def _agg_output_type(func: str) -> FieldType:
    return {
        'SUM':          FieldType.DOUBLE,
        'AVG':          FieldType.DOUBLE,
        'STDDEV':       FieldType.DOUBLE,
        'VARIANCE':     FieldType.DOUBLE,
        'MAX':          FieldType.DOUBLE,
        'MIN':          FieldType.DOUBLE,
        'COUNT':        FieldType.LONG,
        'LAST':         FieldType.UNKNOWN,
        'FIRST':        FieldType.UNKNOWN,
        'COLLECT_LIST': FieldType.UNKNOWN,
    }.get(func, FieldType.UNKNOWN)



def _check_expr(expr_ctx, schema: Schema, node_name: str) -> list[str]:
    """
    Recursively verify all column references exist in schema.
    """
    errors = []
    rule   = type(expr_ctx).__name__

    if rule == 'ColRefContext':
        col = expr_ctx.name().getText()
        if not schema.has(col):
            errors.append(
                f"  [{node_name}] references column '{col}' "
                f"which does not exist in schema {schema}"
            )
        return errors

    if rule in ('NumLitContext', 'StrLitContext', 'TrueLitContext', 'FalseLitContext'):
        return errors

    if rule == 'SimpleCaseExprContext':
        exprs = expr_ctx.expression()
        if exprs:
            errors.extend(_check_expr(exprs[0], schema, node_name))  # subject
        i = 2
        while i < len(exprs):
            errors.extend(_check_expr(exprs[i], schema, node_name))
            i += 2
        if len(exprs) > 1 and (len(exprs) - 1) % 2 == 1:
            errors.extend(_check_expr(exprs[-1], schema, node_name))
        return errors

    
    if rule == 'SearchedCaseExprContext':
        for child in expr_ctx.expression():
            errors.extend(_check_expr(child, schema, node_name))
        return errors

    if hasattr(expr_ctx, 'expression'):
        children = expr_ctx.expression()
        if not isinstance(children, list):
            children = [children]
        for child in children:
            if child is not None:
                errors.extend(_check_expr(child, schema, node_name))

    if hasattr(expr_ctx, 'builtinFunc') and expr_ctx.builtinFunc():
        bf = expr_ctx.builtinFunc()
        if hasattr(bf, 'expression'):
            children = bf.expression()
            if not isinstance(children, list):
                children = [children]
            for child in children:
                if child is not None:
                    errors.extend(_check_expr(child, schema, node_name))

    return errors
