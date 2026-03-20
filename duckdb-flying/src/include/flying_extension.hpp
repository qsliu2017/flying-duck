#pragma once

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/function/table_function.hpp"

namespace flying {

void RegisterBridgeFunctions(duckdb::ExtensionLoader &loader);

// ---- Shared bridge types used by both bridge.cpp and optimizer.cpp ----

struct FlyingQueryBindData : public duckdb::FunctionData {
    std::string server_addr;
    std::string remote_sql;
    duckdb::vector<duckdb::LogicalType> types;
    duckdb::vector<std::string> names;

    duckdb::unique_ptr<duckdb::FunctionData> Copy() const override {
        auto copy = duckdb::make_uniq<FlyingQueryBindData>();
        copy->server_addr = server_addr;
        copy->remote_sql = remote_sql;
        copy->types = types;
        copy->names = names;
        return copy;
    }

    bool Equals(const duckdb::FunctionData &other_p) const override {
        auto &other = other_p.Cast<FlyingQueryBindData>();
        return server_addr == other.server_addr && remote_sql == other.remote_sql;
    }
};

// ---- Shared bridge function pointers for optimizer plan replacement ----

duckdb::unique_ptr<duckdb::FunctionData> FlyingQueryBind(
    duckdb::ClientContext &context,
    duckdb::TableFunctionBindInput &input,
    duckdb::vector<duckdb::LogicalType> &return_types,
    duckdb::vector<duckdb::string> &names);

duckdb::unique_ptr<duckdb::GlobalTableFunctionState> FlyingQueryInit(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInitInput &input);

void FlyingQueryExecute(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInput &data,
    duckdb::DataChunk &output);

} // namespace flying

// DuckDB's generated loader requires this class name
class FlyingExtension : public duckdb::Extension {
public:
    void Load(duckdb::ExtensionLoader &loader) override {
        flying::RegisterBridgeFunctions(loader);
    }

    std::string Name() override {
        return "flying";
    }

    std::string Version() const override {
        return "0.1.0";
    }
};
