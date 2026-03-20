#pragma once

#include "duckdb.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace flying {

enum class Locality : uint8_t {
	LOCAL,
	REMOTE,
	MIXED
};

//! Annotate a plan tree bottom-up with locality information
Locality AnnotateLocality(duckdb::LogicalOperator &op);

//! The optimizer extension that detects S3 parquet scans and rewrites plans
class FlyingOptimizerExtension : public duckdb::OptimizerExtension {
public:
	FlyingOptimizerExtension();

	static void OptimizeFunction(duckdb::OptimizerExtensionInput &input,
	                             duckdb::unique_ptr<duckdb::LogicalOperator> &plan);
};

} // namespace flying
