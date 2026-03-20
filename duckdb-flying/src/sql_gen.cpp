#include "sql_gen.hpp"

#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/common/enums/join_type.hpp"

namespace flying {

using namespace duckdb;

// =========================================================================
// Column name map builder
// =========================================================================

void BuildColumnNameMap(LogicalOperator &op, ColumnNameMap &map) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		for (idx_t i = 0; i < get.names.size(); i++) {
			ColumnBinding binding(get.table_index, i);
			map[binding] = get.names[i];
		}
	}
	for (auto &child : op.children) {
		BuildColumnNameMap(*child, map);
	}
}

// =========================================================================
// Expression to SQL
// =========================================================================

static std::string ComparisonTypeToSQL(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "!=";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		return "";
	}
}

static std::string ValueToSQL(const Value &val) {
	if (val.IsNull()) {
		return "NULL";
	}
	auto &type = val.type();
	if (type == LogicalType::VARCHAR || type.id() == LogicalTypeId::VARCHAR) {
		auto str = val.ToString();
		// Escape single quotes
		std::string escaped;
		for (char ch : str) {
			if (ch == '\'') {
				escaped += "''";
			} else {
				escaped += ch;
			}
		}
		return "'" + escaped + "'";
	}
	return val.ToString();
}

std::string ExprToSQL(Expression &expr, const ColumnNameMap &names) {
	switch (expr.expression_class) {
	case ExpressionClass::BOUND_COLUMN_REF: {
		auto &col_ref = expr.Cast<BoundColumnRefExpression>();
		auto it = names.find(col_ref.binding);
		if (it != names.end()) {
			return it->second;
		}
		// Fallback: use binding as column reference
		return "col_" + std::to_string(col_ref.binding.table_index) + "_" +
		       std::to_string(col_ref.binding.column_index);
	}
	case ExpressionClass::BOUND_CONSTANT: {
		auto &constant = expr.Cast<BoundConstantExpression>();
		return ValueToSQL(constant.value);
	}
	case ExpressionClass::BOUND_COMPARISON: {
		auto &comp = expr.Cast<BoundComparisonExpression>();
		auto left = ExprToSQL(*comp.left, names);
		auto right = ExprToSQL(*comp.right, names);
		auto op = ComparisonTypeToSQL(comp.type);
		if (left.empty() || right.empty() || op.empty()) {
			return "";
		}
		return "(" + left + " " + op + " " + right + ")";
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		std::string op_str = (expr.type == ExpressionType::CONJUNCTION_AND) ? " AND " : " OR ";
		std::string result;
		for (idx_t i = 0; i < conj.children.size(); i++) {
			auto child_sql = ExprToSQL(*conj.children[i], names);
			if (child_sql.empty()) {
				return "";
			}
			if (i > 0) {
				result += op_str;
			}
			result += child_sql;
		}
		return "(" + result + ")";
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		// Check if it's an operator (e.g., +, -, *, /)
		if (func.is_operator && func.children.size() == 2) {
			auto left = ExprToSQL(*func.children[0], names);
			auto right = ExprToSQL(*func.children[1], names);
			if (left.empty() || right.empty()) {
				return "";
			}
			return "(" + left + " " + func.function.name + " " + right + ")";
		}
		// Regular function call
		std::string result = func.function.name + "(";
		for (idx_t i = 0; i < func.children.size(); i++) {
			if (i > 0) {
				result += ", ";
			}
			auto child_sql = ExprToSQL(*func.children[i], names);
			if (child_sql.empty()) {
				return "";
			}
			result += child_sql;
		}
		result += ")";
		return result;
	}
	case ExpressionClass::BOUND_AGGREGATE: {
		auto &agg = expr.Cast<BoundAggregateExpression>();
		std::string result = agg.function.name + "(";
		if (agg.children.empty()) {
			// COUNT(*) case
			result += "*";
		} else {
			for (idx_t i = 0; i < agg.children.size(); i++) {
				if (i > 0) {
					result += ", ";
				}
				auto child_sql = ExprToSQL(*agg.children[i], names);
				if (child_sql.empty()) {
					return "";
				}
				result += child_sql;
			}
		}
		result += ")";
		return result;
	}
	case ExpressionClass::BOUND_CAST: {
		auto &cast = expr.Cast<BoundCastExpression>();
		auto child_sql = ExprToSQL(*cast.child, names);
		if (child_sql.empty()) {
			return "";
		}
		return "CAST(" + child_sql + " AS " + cast.return_type.ToString() + ")";
	}
	case ExpressionClass::BOUND_REF: {
		// BoundReferenceExpression - references output column by index
		auto &ref = expr.Cast<BoundReferenceExpression>();
		// These are used in projections above aggregates; we just use the index
		return "col" + std::to_string(ref.index);
	}
	default:
		// Unsupported expression type
		return "";
	}
}

// =========================================================================
// Plan to SQL
// =========================================================================

static std::string JoinTypeToSQL(JoinType type) {
	switch (type) {
	case JoinType::INNER:
		return "INNER JOIN";
	case JoinType::LEFT:
		return "LEFT JOIN";
	case JoinType::RIGHT:
		return "RIGHT JOIN";
	case JoinType::OUTER:
		return "FULL OUTER JOIN";
	default:
		return "";
	}
}

std::string PlanToSQL(LogicalOperator &op, const ColumnNameMap &names) {
	switch (op.type) {

	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		if (get.function.name == "parquet_scan" && !get.parameters.empty()) {
			auto path = get.parameters[0].ToString();
			return "read_parquet('" + path + "')";
		}
		// Non-parquet table function or base table - unsupported for remote
		return "";
	}

	case LogicalOperatorType::LOGICAL_FILTER: {
		if (op.children.size() != 1) {
			return "";
		}
		auto child_sql = PlanToSQL(*op.children[0], names);
		if (child_sql.empty()) {
			return "";
		}

		// Combine all filter expressions with AND
		std::string where_clause;
		for (idx_t i = 0; i < op.expressions.size(); i++) {
			auto expr_sql = ExprToSQL(*op.expressions[i], names);
			if (expr_sql.empty()) {
				return "";
			}
			if (i > 0) {
				where_clause += " AND ";
			}
			where_clause += expr_sql;
		}

		return "SELECT * FROM (" + child_sql + ") AS __t WHERE " + where_clause;
	}

	case LogicalOperatorType::LOGICAL_PROJECTION: {
		if (op.children.size() != 1) {
			return "";
		}
		auto child_sql = PlanToSQL(*op.children[0], names);
		if (child_sql.empty()) {
			return "";
		}

		std::string select_list;
		for (idx_t i = 0; i < op.expressions.size(); i++) {
			if (i > 0) {
				select_list += ", ";
			}
			auto expr_sql = ExprToSQL(*op.expressions[i], names);
			if (expr_sql.empty()) {
				return "";
			}
			select_list += expr_sql;
		}

		return "SELECT " + select_list + " FROM (" + child_sql + ") AS __t";
	}

	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		if (op.children.size() != 2) {
			return "";
		}
		auto &join = op.Cast<LogicalComparisonJoin>();
		auto join_str = JoinTypeToSQL(join.join_type);
		if (join_str.empty()) {
			return "";
		}

		auto left_sql = PlanToSQL(*op.children[0], names);
		auto right_sql = PlanToSQL(*op.children[1], names);
		if (left_sql.empty() || right_sql.empty()) {
			return "";
		}

		// Build ON clause from join conditions
		std::string on_clause;
		for (idx_t i = 0; i < join.conditions.size(); i++) {
			auto &cond = join.conditions[i];
			auto left_expr = ExprToSQL(*cond.left, names);
			auto right_expr = ExprToSQL(*cond.right, names);
			auto comp = ComparisonTypeToSQL(cond.comparison);
			if (left_expr.empty() || right_expr.empty() || comp.empty()) {
				return "";
			}
			if (i > 0) {
				on_clause += " AND ";
			}
			on_clause += left_expr + " " + comp + " " + right_expr;
		}

		return "SELECT * FROM (" + left_sql + ") AS __l " + join_str + " (" + right_sql +
		       ") AS __r ON " + on_clause;
	}

	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		if (op.children.size() != 1) {
			return "";
		}
		auto &agg = op.Cast<LogicalAggregate>();
		auto child_sql = PlanToSQL(*op.children[0], names);
		if (child_sql.empty()) {
			return "";
		}

		// Build select list: groups + aggregates
		std::string select_list;
		std::string group_by;

		// Groups come first
		for (idx_t i = 0; i < agg.groups.size(); i++) {
			auto expr_sql = ExprToSQL(*agg.groups[i], names);
			if (expr_sql.empty()) {
				return "";
			}
			if (i > 0) {
				select_list += ", ";
				group_by += ", ";
			}
			select_list += expr_sql;
			group_by += expr_sql;
		}

		// Then aggregates (from expressions)
		for (idx_t i = 0; i < op.expressions.size(); i++) {
			auto expr_sql = ExprToSQL(*op.expressions[i], names);
			if (expr_sql.empty()) {
				return "";
			}
			if (!select_list.empty()) {
				select_list += ", ";
			}
			select_list += expr_sql;
		}

		std::string result = "SELECT " + select_list + " FROM (" + child_sql + ") AS __t";
		if (!group_by.empty()) {
			result += " GROUP BY " + group_by;
		}
		return result;
	}

	case LogicalOperatorType::LOGICAL_LIMIT: {
		if (op.children.size() != 1) {
			return "";
		}
		auto &limit = op.Cast<LogicalLimit>();
		auto child_sql = PlanToSQL(*op.children[0], names);
		if (child_sql.empty()) {
			return "";
		}

		std::string result = "SELECT * FROM (" + child_sql + ") AS __t";
		if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			result += " LIMIT " + std::to_string(limit.limit_val.GetConstantValue());
		} else {
			// Non-constant limit - unsupported
			return "";
		}
		if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			result += " OFFSET " + std::to_string(limit.offset_val.GetConstantValue());
		}
		return result;
	}

	case LogicalOperatorType::LOGICAL_ORDER_BY: {
		if (op.children.size() != 1) {
			return "";
		}
		auto &order = op.Cast<LogicalOrder>();
		auto child_sql = PlanToSQL(*op.children[0], names);
		if (child_sql.empty()) {
			return "";
		}

		std::string order_clause;
		for (idx_t i = 0; i < order.orders.size(); i++) {
			auto &ord = order.orders[i];
			auto expr_sql = ExprToSQL(*ord.expression, names);
			if (expr_sql.empty()) {
				return "";
			}
			if (i > 0) {
				order_clause += ", ";
			}
			order_clause += expr_sql;
			if (ord.type == OrderType::DESCENDING) {
				order_clause += " DESC";
			}
			if (ord.null_order == OrderByNullType::NULLS_FIRST) {
				order_clause += " NULLS FIRST";
			} else if (ord.null_order == OrderByNullType::NULLS_LAST) {
				order_clause += " NULLS LAST";
			}
		}

		return "SELECT * FROM (" + child_sql + ") AS __t ORDER BY " + order_clause;
	}

	default:
		// Unsupported operator type
		return "";
	}
}

} // namespace flying
