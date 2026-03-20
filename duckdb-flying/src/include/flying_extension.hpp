#pragma once

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace flying {

void RegisterBridgeFunctions(duckdb::ExtensionLoader &loader);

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
