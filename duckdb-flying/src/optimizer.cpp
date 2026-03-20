#include "optimizer.hpp"
#include "sql_gen.hpp"
#include "flying_extension.hpp"
#include "flyingduck_client.h"

#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"

#include <cstring>

namespace flying {

using namespace duckdb;

// =========================================================================
// Locality annotation
// =========================================================================

static bool IsS3ParquetScan(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = op.Cast<LogicalGet>();
	if (get.function.name != "parquet_scan") {
		return false;
	}
	if (get.parameters.empty()) {
		return false;
	}
	auto path = get.parameters[0].ToString();
	return path.rfind("s3://", 0) == 0;
}

Locality AnnotateLocality(LogicalOperator &op) {
	// Leaf node
	if (op.children.empty()) {
		return IsS3ParquetScan(op) ? Locality::REMOTE : Locality::LOCAL;
	}

	// Single child — inherit
	if (op.children.size() == 1) {
		return AnnotateLocality(*op.children[0]);
	}

	// Multiple children (joins, etc.)
	Locality first = AnnotateLocality(*op.children[0]);
	for (idx_t i = 1; i < op.children.size(); i++) {
		Locality child_loc = AnnotateLocality(*op.children[i]);
		if (child_loc != first) {
			return Locality::MIXED;
		}
	}
	return first;
}

// =========================================================================
// Helper: build a replacement LogicalGet using flying_query
// =========================================================================

static unique_ptr<LogicalOperator> MakeFlyingQueryGet(const string &server_addr,
                                                       const string &generated_sql,
                                                       const vector<LogicalType> &types,
                                                       const vector<string> &names) {
	// Construct bind data
	auto bind_data = make_uniq<FlyingQueryBindData>();
	bind_data->server_addr = server_addr;
	bind_data->remote_sql = generated_sql;
	bind_data->types = types;
	bind_data->names = names;

	// Construct the TableFunction object
	TableFunction func("flying_query",
	                   {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                   FlyingQueryExecute, FlyingQueryBind, FlyingQueryInit);
	func.projection_pushdown = false;

	// Build the LogicalGet replacement
	auto get = make_uniq<LogicalGet>(0, func, std::move(bind_data), types, names);
	return std::move(get);
}

// =========================================================================
// Helper: upload local data to server, returns temp table name
// =========================================================================

static string UploadLocalSubtree(ClientContext &context, const string &server_addr,
                                  LogicalOperator &local_child, int upload_id) {
	string temp_name = "__flying_" + std::to_string(upload_id);

	// Generate SQL for the local subtree
	ColumnNameMap col_names;
	BuildColumnNameMap(local_child, col_names);
	// For local subtrees, we can't generate SQL from plan (it may reference local tables).
	// Instead, we generate a simple "SELECT * FROM <source>" if it's a simple get,
	// or fall back to using the plan's column names to create the table on the server.
	// For MVP, we only support local LogicalGet with a base table.

	// The local child might be complex, but for the hybrid case the plan says
	// to generate SQL and run it locally, then upload results.
	// We execute the original local plan by generating SQL from it.
	// Since local subtrees don't have S3 scans, we can't easily regenerate SQL.
	// Instead, we materialize the local data and upload via VALUES.

	// We need to materialize the local subtree's data. Since we're in the optimizer
	// (pre-execution), we need to execute the local part separately.
	// The simplest approach: collect column names from the local child, then
	// build a query that the main DuckDB can execute.

	// For the local side, we need to reconstruct a query. If PlanToSQL succeeds
	// on the local subtree, great. Otherwise, this is unsupported.
	string local_sql = PlanToSQL(local_child, col_names);
	if (local_sql.empty()) {
		return ""; // Signal failure
	}

	// Execute local query and upload to server
	auto &db = DatabaseInstance::GetDatabase(context);
	Connection local_conn(db);
	auto result = local_conn.Query(local_sql);
	if (result->HasError()) {
		return "";
	}

	auto types = result->types;
	auto result_names = result->names;

	// Build CREATE TABLE via VALUES
	string create_sql = "CREATE OR REPLACE TABLE " + temp_name + " AS SELECT * FROM (VALUES ";

	int64_t total_rows = 0;
	bool first_row = true;
	while (true) {
		auto chunk = result->Fetch();
		if (!chunk || chunk->size() == 0) {
			break;
		}

		for (idx_t r = 0; r < chunk->size(); r++) {
			if (!first_row) {
				create_sql += ", ";
			}
			create_sql += "(";
			for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
				if (c > 0) {
					create_sql += ", ";
				}
				auto val = chunk->GetValue(c, r);
				if (val.IsNull()) {
					create_sql += "NULL";
				} else if (types[c] == LogicalType::VARCHAR) {
					auto str = val.ToString();
					string escaped;
					for (char ch : str) {
						if (ch == '\'') {
							escaped += "''";
						} else {
							escaped += ch;
						}
					}
					create_sql += "'" + escaped + "'";
				} else {
					create_sql += val.ToString();
				}
			}
			create_sql += ")";
			first_row = false;
			total_rows++;
		}
	}

	if (total_rows == 0) {
		return ""; // Empty local table, can't upload
	}

	// Add column aliases
	create_sql += ") AS t(";
	for (size_t i = 0; i < result_names.size(); i++) {
		if (i > 0) {
			create_sql += ", ";
		}
		create_sql += result_names[i];
	}
	create_sql += ")";

	// Execute on server
	FdClient *client = fd_client_new(server_addr.c_str());
	if (!client) {
		return "";
	}

	FdResult *exec_result = fd_client_execute(client, create_sql.c_str());
	const char *err = fd_result_error(exec_result);
	if (err) {
		fd_result_free(exec_result);
		fd_client_free(client);
		return "";
	}

	fd_result_free(exec_result);
	fd_client_free(client);

	return temp_name;
}

// =========================================================================
// Optimizer entry point
// =========================================================================

FlyingOptimizerExtension::FlyingOptimizerExtension() {
	optimize_function = OptimizeFunction;
}

void FlyingOptimizerExtension::OptimizeFunction(OptimizerExtensionInput &input,
                                                 unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;

	// Check if auto-offload is enabled
	Value auto_offload_val;
	if (!context.TryGetCurrentSetting("flying_auto_offload", auto_offload_val)) {
		return;
	}
	if (!auto_offload_val.GetValue<bool>()) {
		return;
	}

	// Get server address
	Value server_addr_val;
	if (!context.TryGetCurrentSetting("flying_server_addr", server_addr_val)) {
		return;
	}
	auto server_addr = server_addr_val.GetValue<string>();
	if (server_addr.empty()) {
		return;
	}

	// Annotate the plan
	Locality loc = AnnotateLocality(*plan);

	if (loc == Locality::LOCAL) {
		// All local — nothing to do
		return;
	}

	if (loc == Locality::REMOTE) {
		// All remote — generate SQL for the entire plan and replace
		ColumnNameMap col_names;
		BuildColumnNameMap(*plan, col_names);
		string sql = PlanToSQL(*plan, col_names);
		if (sql.empty()) {
			// Unsupported pattern — fall back to local
			return;
		}

		auto types = plan->types;
		// Collect output names from the plan
		vector<string> names;
		// Get column names from plan output bindings
		// The plan's types are set, but names need to be collected from the top-level operator
		if (plan->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			// For projections, use expression aliases or generate names
			for (idx_t i = 0; i < plan->expressions.size(); i++) {
				if (!plan->expressions[i]->alias.empty()) {
					names.push_back(plan->expressions[i]->alias);
				} else {
					names.push_back("col" + std::to_string(i));
				}
			}
		} else if (plan->type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = plan->Cast<LogicalGet>();
			names = get.names;
		} else {
			// For other operators, generate generic names
			for (idx_t i = 0; i < types.size(); i++) {
				names.push_back("col" + std::to_string(i));
			}
		}

		auto replacement = MakeFlyingQueryGet(server_addr, sql, types, names);
		plan = std::move(replacement);
		return;
	}

	// MIXED locality — handle hybrid joins
	if (plan->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN && plan->children.size() == 2) {
		Locality left_loc = AnnotateLocality(*plan->children[0]);
		Locality right_loc = AnnotateLocality(*plan->children[1]);

		// We need exactly one LOCAL and one REMOTE child
		int local_idx = -1;
		int remote_idx = -1;
		if (left_loc == Locality::LOCAL && right_loc == Locality::REMOTE) {
			local_idx = 0;
			remote_idx = 1;
		} else if (left_loc == Locality::REMOTE && right_loc == Locality::LOCAL) {
			local_idx = 1;
			remote_idx = 0;
		} else {
			// Both mixed or other unsupported combo
			return;
		}

		static int upload_counter = 0;
		string temp_table = UploadLocalSubtree(context, server_addr,
		                                        *plan->children[local_idx], upload_counter++);
		if (temp_table.empty()) {
			return; // Upload failed, fall back to local
		}

		// Generate SQL for the remote child
		ColumnNameMap col_names;
		BuildColumnNameMap(*plan->children[remote_idx], col_names);
		string remote_sql = PlanToSQL(*plan->children[remote_idx], col_names);
		if (remote_sql.empty()) {
			return;
		}

		// Build column name map for the local child (now on server as temp table)
		ColumnNameMap local_col_names;
		BuildColumnNameMap(*plan->children[local_idx], local_col_names);

		// Build the combined join SQL referencing the uploaded temp table
		auto &join = plan->Cast<LogicalComparisonJoin>();
		string join_type_str;
		switch (join.join_type) {
		case JoinType::INNER:
			join_type_str = "INNER JOIN";
			break;
		case JoinType::LEFT:
			join_type_str = "LEFT JOIN";
			break;
		case JoinType::RIGHT:
			join_type_str = "RIGHT JOIN";
			break;
		case JoinType::OUTER:
			join_type_str = "FULL OUTER JOIN";
			break;
		default:
			return; // Unsupported join type
		}

		// Merge both column name maps for join condition expression resolution
		ColumnNameMap all_names;
		for (auto &kv : col_names) {
			all_names[kv.first] = kv.second;
		}
		for (auto &kv : local_col_names) {
			all_names[kv.first] = kv.second;
		}

		// Build ON clause
		string on_clause;
		for (idx_t i = 0; i < join.conditions.size(); i++) {
			auto &cond = join.conditions[i];
			auto left_expr = ExprToSQL(*cond.left, all_names);
			auto right_expr = ExprToSQL(*cond.right, all_names);
			if (left_expr.empty() || right_expr.empty()) {
				return;
			}
			string comp;
			switch (cond.comparison) {
			case ExpressionType::COMPARE_EQUAL:
				comp = "=";
				break;
			case ExpressionType::COMPARE_NOTEQUAL:
				comp = "!=";
				break;
			case ExpressionType::COMPARE_LESSTHAN:
				comp = "<";
				break;
			case ExpressionType::COMPARE_GREATERTHAN:
				comp = ">";
				break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				comp = "<=";
				break;
			case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
				comp = ">=";
				break;
			default:
				return;
			}
			if (i > 0) {
				on_clause += " AND ";
			}
			on_clause += left_expr + " " + comp + " " + right_expr;
		}

		// Build combined SQL with correct ordering (left child = __l, right child = __r)
		string left_sql, right_sql;
		if (local_idx == 0) {
			left_sql = "SELECT * FROM " + temp_table;
			right_sql = remote_sql;
		} else {
			left_sql = remote_sql;
			right_sql = "SELECT * FROM " + temp_table;
		}

		string combined_sql = "SELECT * FROM (" + left_sql + ") AS __l " +
		                      join_type_str + " (" + right_sql + ") AS __r ON " + on_clause;

		auto types = plan->types;
		vector<string> names;
		for (idx_t i = 0; i < types.size(); i++) {
			names.push_back("col" + std::to_string(i));
		}

		auto replacement = MakeFlyingQueryGet(server_addr, combined_sql, types, names);
		plan = std::move(replacement);
		return;
	}

	// For other MIXED patterns (e.g., filter over a mixed join), check if the
	// root is a simple operator over a MIXED join child
	if (plan->children.size() == 1) {
		// Recurse: try to rewrite the child
		Locality child_loc = AnnotateLocality(*plan->children[0]);
		if (child_loc == Locality::MIXED) {
			// Let the optimizer handle the child subtree by recursing
			OptimizeFunction(input, plan->children[0]);
		}
	}
}

} // namespace flying
