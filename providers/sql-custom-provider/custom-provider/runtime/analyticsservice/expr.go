package analyticsservice

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)


// exprToSQL converts an Expression proto to a PostgreSQL expression string.
// ColumnRef nodes emit plain quoted identifiers; the declared schema guarantees
// the correct column types so no JSONB extraction or text-to-numeric casts are
// applied to column references.
func exprToSQL(expr *analyticsservicepb.Expression) (string, error) {
	if expr == nil {
		return "true", nil
	}
	switch e := expr.GetExpr().(type) {
	case *analyticsservicepb.Expression_ColumnRef:
		return pgx.Identifier{e.ColumnRef.GetName()}.Sanitize(), nil

	case *analyticsservicepb.Expression_Literal:
		return literalToSQL(e.Literal), nil

	case *analyticsservicepb.Expression_Comparison:
		left, err := exprToSQL(e.Comparison.GetLeft())
		if err != nil {
			return "", err
		}
		right, err := exprToSQL(e.Comparison.GetRight())
		if err != nil {
			return "", err
		}
		op, err := compareOpToSQL(e.Comparison.GetOperator())
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s %s %s)", left, op, right), nil

	case *analyticsservicepb.Expression_Logical:
		parts := make([]string, 0, len(e.Logical.GetOperands()))
		for _, operand := range e.Logical.GetOperands() {
			s, err := exprToSQL(operand)
			if err != nil {
				return "", err
			}
			parts = append(parts, s)
		}
		switch e.Logical.GetOperator() {
		case analyticsservicepb.LogicalOperator_AND:
			return "(" + strings.Join(parts, " AND ") + ")", nil
		case analyticsservicepb.LogicalOperator_OR:
			return "(" + strings.Join(parts, " OR ") + ")", nil
		case analyticsservicepb.LogicalOperator_NOT:
			if len(parts) == 0 {
				return "true", nil
			}
			return "NOT " + parts[0], nil
		default:
			return "", fmt.Errorf("unsupported logical operator %v", e.Logical.GetOperator())
		}

	case *analyticsservicepb.Expression_Arithmetic:
		left, err := exprToSQL(e.Arithmetic.GetLeft())
		if err != nil {
			return "", err
		}
		right, err := exprToSQL(e.Arithmetic.GetRight())
		if err != nil {
			return "", err
		}
		op, err := arithmeticOpToSQL(e.Arithmetic.GetOperator())
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("((%s)::numeric %s (%s)::numeric)", left, op, right), nil

	case *analyticsservicepb.Expression_Between:
		val, err := exprToSQL(e.Between.GetValue())
		if err != nil {
			return "", err
		}
		lo, err := exprToSQL(e.Between.GetLower())
		if err != nil {
			return "", err
		}
		hi, err := exprToSQL(e.Between.GetUpper())
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s BETWEEN %s AND %s)", val, lo, hi), nil

	case *analyticsservicepb.Expression_IsNull:
		operand, err := exprToSQL(e.IsNull.GetOperand())
		if err != nil {
			return "", err
		}
		if e.IsNull.GetNegated() {
			return fmt.Sprintf("(%s IS NOT NULL)", operand), nil
		}
		return fmt.Sprintf("(%s IS NULL)", operand), nil

	case *analyticsservicepb.Expression_CaseExpr:
		var sb strings.Builder
		sb.WriteString("CASE")
		for _, w := range e.CaseExpr.GetWhens() {
			cond, err := exprToSQL(w.GetCondition())
			if err != nil {
				return "", err
			}
			res, err := exprToSQL(w.GetResult())
			if err != nil {
				return "", err
			}
			sb.WriteString(fmt.Sprintf(" WHEN %s THEN %s", cond, res))
		}
		if e.CaseExpr.GetElseExpr() != nil {
			el, err := exprToSQL(e.CaseExpr.GetElseExpr())
			if err != nil {
				return "", err
			}
			sb.WriteString(" ELSE " + el)
		}
		sb.WriteString(" END")
		return sb.String(), nil

	case *analyticsservicepb.Expression_Function:
		args := make([]string, 0, len(e.Function.GetArgs()))
		for _, a := range e.Function.GetArgs() {
			s, err := exprToSQL(a)
			if err != nil {
				return "", err
			}
			args = append(args, s)
		}
		return fmt.Sprintf("%s(%s)", e.Function.GetName(), strings.Join(args, ", ")), nil
	}
	return "true", nil
}

func literalToSQL(lit *analyticsservicepb.Literal) string {
	if lit == nil {
		return "NULL"
	}
	switch v := lit.GetValue().(type) {
	case *analyticsservicepb.Literal_StringVal:
		return fmt.Sprintf("'%s'", strings.ReplaceAll(v.StringVal, "'", "''"))
	case *analyticsservicepb.Literal_DoubleVal:
		return strconv.FormatFloat(v.DoubleVal, 'g', -1, 64)
	case *analyticsservicepb.Literal_IntVal:
		return strconv.FormatInt(v.IntVal, 10)
	case *analyticsservicepb.Literal_BoolVal:
		if v.BoolVal {
			return "true"
		}
		return "false"
	}
	return "NULL"
}

func compareOpToSQL(op analyticsservicepb.CompareOp) (string, error) {
	switch op {
	case analyticsservicepb.CompareOp_EQ:
		return "=", nil
	case analyticsservicepb.CompareOp_NEQ:
		return "<>", nil
	case analyticsservicepb.CompareOp_GT:
		return ">", nil
	case analyticsservicepb.CompareOp_LT:
		return "<", nil
	case analyticsservicepb.CompareOp_GTE:
		return ">=", nil
	case analyticsservicepb.CompareOp_LTE:
		return "<=", nil
	}
	return "", fmt.Errorf("unsupported comparison operator %v", op)
}

func arithmeticOpToSQL(op analyticsservicepb.ArithmeticOp) (string, error) {
	switch op {
	case analyticsservicepb.ArithmeticOp_ADD:
		return "+", nil
	case analyticsservicepb.ArithmeticOp_SUBTRACT:
		return "-", nil
	case analyticsservicepb.ArithmeticOp_MULTIPLY:
		return "*", nil
	case analyticsservicepb.ArithmeticOp_DIVIDE:
		return "/", nil
	}
	return "", fmt.Errorf("unsupported arithmetic operator %v", op)
}

// aggExprToSQL converts an AggExpr to a PostgreSQL aggregate expression.
// tsCol is the timestamp column used for FIRST/LAST ordering:
//   - "_inserted_at" for relations derived from stream sources
//   - "updated_at"   for relations derived from KV state tables
//
// When tsCol is empty (e.g. in plan output), FIRST/LAST use an unordered
// aggregate — the result is non-deterministic but syntactically valid.
func aggExprToSQL(ae *analyticsservicepb.AggExpr, tsCol string) (string, error) {
	inputSQL, err := exprToSQL(ae.GetInput())
	if err != nil {
		return "", err
	}
	numericInput := fmt.Sprintf("(%s)::numeric", inputSQL)

	switch ae.GetFunction() {
	case analyticsservicepb.AggFunc_SUM:
		return fmt.Sprintf("SUM(%s)", numericInput), nil
	case analyticsservicepb.AggFunc_COUNT:
		return "COUNT(*)", nil
	case analyticsservicepb.AggFunc_AVG:
		return fmt.Sprintf("AVG(%s)", numericInput), nil
	case analyticsservicepb.AggFunc_MAX:
		return fmt.Sprintf("MAX(%s)", numericInput), nil
	case analyticsservicepb.AggFunc_MIN:
		return fmt.Sprintf("MIN(%s)", numericInput), nil
	case analyticsservicepb.AggFunc_LAST:
		if tsCol != "" {
			return fmt.Sprintf("(array_agg(%s ORDER BY %s DESC))[1]", inputSQL, pgx.Identifier{tsCol}.Sanitize()), nil
		}
		return fmt.Sprintf("(array_agg(%s))[1]", inputSQL), nil
	case analyticsservicepb.AggFunc_FIRST:
		if tsCol != "" {
			return fmt.Sprintf("(array_agg(%s ORDER BY %s ASC))[1]", inputSQL, pgx.Identifier{tsCol}.Sanitize()), nil
		}
		return fmt.Sprintf("(array_agg(%s))[1]", inputSQL), nil
	case analyticsservicepb.AggFunc_STDDEV:
		return fmt.Sprintf("STDDEV(%s)", numericInput), nil
	case analyticsservicepb.AggFunc_VARIANCE:
		return fmt.Sprintf("VARIANCE(%s)", numericInput), nil
	case analyticsservicepb.AggFunc_COLLECT_LIST:
		return fmt.Sprintf("array_agg(%s)", inputSQL), nil
	}
	return "COUNT(*)", nil
}
