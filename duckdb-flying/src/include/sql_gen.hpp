#pragma once

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/column_binding.hpp"

#include <string>
#include <unordered_map>

namespace flying {

//! Map from ColumnBinding (table_index, column_index) to column name
struct ColumnBindingHash {
	size_t operator()(const duckdb::ColumnBinding &b) const {
		return std::hash<duckdb::idx_t>()(b.table_index) ^ (std::hash<duckdb::idx_t>()(b.column_index) << 32);
	}
};
struct ColumnBindingEq {
	bool operator()(const duckdb::ColumnBinding &a, const duckdb::ColumnBinding &b) const {
		return a.table_index == b.table_index && a.column_index == b.column_index;
	}
};
using ColumnNameMap = std::unordered_map<duckdb::ColumnBinding, std::string, ColumnBindingHash, ColumnBindingEq>;

//! Build a column name map from all LogicalGet nodes in the subtree
void BuildColumnNameMap(duckdb::LogicalOperator &op, ColumnNameMap &map);

//! Convert a logical plan subtree to SQL text.
//! Returns empty string if the pattern is unsupported (signals fallback).
std::string PlanToSQL(duckdb::LogicalOperator &op, const ColumnNameMap &names);

//! Convert an expression to SQL text.
//! Returns empty string for unsupported expressions.
std::string ExprToSQL(duckdb::Expression &expr, const ColumnNameMap &names);

} // namespace flying
