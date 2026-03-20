#include "flying_extension.hpp"
#include "optimizer.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"

namespace flying {

static void LoadInternal(duckdb::ExtensionLoader &loader) {
    RegisterBridgeFunctions(loader);

    // Register settings and optimizer
    auto &db = loader.GetDatabaseInstance();
    auto &config = duckdb::DBConfig::GetConfig(db);

    config.AddExtensionOption("flying_server_addr",
                              "Address of the flyingduck server (e.g. 'http://[::1]:50051')",
                              duckdb::LogicalType::VARCHAR,
                              duckdb::Value(""));

    config.AddExtensionOption("flying_auto_offload",
                              "Automatically offload S3 parquet scans to flyingduck server",
                              duckdb::LogicalType::BOOLEAN,
                              duckdb::Value::BOOLEAN(false));

    config.optimizer_extensions.push_back(FlyingOptimizerExtension());
}

} // namespace flying

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(flying, loader) {
    flying::LoadInternal(loader);
}

}
