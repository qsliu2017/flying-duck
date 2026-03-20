#include "flying_extension.hpp"
#include "flyingduck_client.h"

#include "duckdb/function/table_function.hpp"
#include "duckdb/common/arrow/arrow.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"

#include <cstring>

namespace flying {

// ---- Forward declarations ----
static duckdb::LogicalType ArrowFormatToDuckDB(const char *format);
static void CopyArrowToDuckDB(duckdb::Vector &vec, ArrowArray *array,
                               duckdb::idx_t count, const duckdb::LogicalType &type);

// =========================================================================
// flying_query(addr, sql) — streaming DownloadSource
// =========================================================================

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

struct FlyingQueryGlobalState : public duckdb::GlobalTableFunctionState {
    FdClient *client = nullptr;
    FdStream *stream = nullptr;
    ArrowArrayStream arrow_stream;
    bool stream_initialized = false;
    bool finished = false;

    ArrowArray current_batch;
    bool has_batch = false;

    ~FlyingQueryGlobalState() {
        if (has_batch && current_batch.release) {
            current_batch.release(&current_batch);
        }
        if (stream_initialized && arrow_stream.release) {
            arrow_stream.release(&arrow_stream);
        }
        if (stream) {
            fd_stream_free(stream);
        }
        if (client) {
            fd_client_free(client);
        }
    }

    duckdb::idx_t MaxThreads() const override {
        return 1;
    }
};

// Discover schema by running a LIMIT 0 probe
static bool ProbeSchema(const std::string &addr, const std::string &sql,
                         duckdb::vector<duckdb::LogicalType> &return_types,
                         duckdb::vector<duckdb::string> &names) {
    FdClient *client = fd_client_new(addr.c_str());
    if (!client) return false;

    auto probe_sql = "SELECT * FROM (" + sql + ") AS __probe LIMIT 0";
    FdResult *result = fd_client_execute(client, probe_sql.c_str());

    const char *err = fd_result_error(result);
    if (err) {
        fd_result_free(result);
        fd_client_free(client);
        return false;
    }

    ArrowArrayStream stream;
    memset(&stream, 0, sizeof(stream));
    int rc = fd_result_to_arrow_stream(result, &stream);

    bool ok = false;
    if (rc == 0 && stream.get_schema) {
        ArrowSchema schema;
        memset(&schema, 0, sizeof(schema));
        if (stream.get_schema(&stream, &schema) == 0) {
            for (int64_t i = 0; i < schema.n_children; i++) {
                auto *child = schema.children[i];
                names.push_back(child->name ? child->name : "col_" + std::to_string(i));
                return_types.push_back(ArrowFormatToDuckDB(child->format));
            }
            ok = !return_types.empty();
            if (schema.release) schema.release(&schema);
        }
        if (stream.release) stream.release(&stream);
    }

    fd_result_free(result);
    fd_client_free(client);
    return ok;
}

static duckdb::unique_ptr<duckdb::FunctionData> FlyingQueryBind(
    duckdb::ClientContext &context,
    duckdb::TableFunctionBindInput &input,
    duckdb::vector<duckdb::LogicalType> &return_types,
    duckdb::vector<duckdb::string> &names) {

    auto bind_data = duckdb::make_uniq<FlyingQueryBindData>();
    bind_data->server_addr = input.inputs[0].GetValue<duckdb::string>();
    bind_data->remote_sql = input.inputs[1].GetValue<duckdb::string>();

    if (!ProbeSchema(bind_data->server_addr, bind_data->remote_sql, return_types, names)) {
        throw duckdb::IOException("Schema probe failed for: " + bind_data->remote_sql);
    }

    bind_data->types = return_types;
    bind_data->names = names;
    return bind_data;
}

static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> FlyingQueryInit(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInitInput &input) {

    auto state = duckdb::make_uniq<FlyingQueryGlobalState>();
    auto &bind_data = input.bind_data->Cast<FlyingQueryBindData>();

    state->client = fd_client_new(bind_data.server_addr.c_str());
    if (!state->client) {
        throw duckdb::IOException("Failed to connect to flyingduck");
    }

    // Start streaming execute
    state->stream = fd_client_execute_stream(state->client, bind_data.remote_sql.c_str());
    if (!state->stream) {
        throw duckdb::IOException("Failed to start streaming query");
    }

    // Get the ArrowArrayStream from the streaming result
    memset(&state->arrow_stream, 0, sizeof(state->arrow_stream));
    if (fd_stream_to_arrow_stream(state->stream, &state->arrow_stream) != 0) {
        throw duckdb::IOException("Failed to get arrow stream");
    }
    state->stream_initialized = true;

    return state;
}

static void FlyingQueryExecute(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInput &data,
    duckdb::DataChunk &output) {

    auto &state = data.global_state->Cast<FlyingQueryGlobalState>();

    if (state.finished) {
        output.SetCardinality(0);
        return;
    }

    // Free previous batch
    if (state.has_batch && state.current_batch.release) {
        state.current_batch.release(&state.current_batch);
        state.has_batch = false;
    }

    // Pull next batch from the streaming ArrowArrayStream
    // This blocks on the gRPC stream (backpressure!)
    memset(&state.current_batch, 0, sizeof(state.current_batch));
    int rc = state.arrow_stream.get_next(&state.arrow_stream, &state.current_batch);
    if (rc != 0 || !state.current_batch.release) {
        state.finished = true;
        output.SetCardinality(0);
        return;
    }

    state.has_batch = true;
    auto n_rows = static_cast<duckdb::idx_t>(state.current_batch.length);
    if (n_rows == 0) {
        state.finished = true;
        output.SetCardinality(0);
        return;
    }

    output.SetCardinality(n_rows);

    auto &bind_data = data.bind_data->Cast<FlyingQueryBindData>();
    for (duckdb::idx_t col = 0; col < output.ColumnCount(); col++) {
        CopyArrowToDuckDB(output.data[col], state.current_batch.children[col],
                          n_rows, bind_data.types[col]);
    }
}

// =========================================================================
// flying_upload(addr, table_name, sql) — UploadSource
// =========================================================================

struct FlyingUploadBindData : public duckdb::FunctionData {
    std::string server_addr;
    std::string table_name;
    std::string local_sql;

    duckdb::unique_ptr<duckdb::FunctionData> Copy() const override {
        auto copy = duckdb::make_uniq<FlyingUploadBindData>();
        copy->server_addr = server_addr;
        copy->table_name = table_name;
        copy->local_sql = local_sql;
        return copy;
    }

    bool Equals(const duckdb::FunctionData &other_p) const override {
        auto &other = other_p.Cast<FlyingUploadBindData>();
        return server_addr == other.server_addr &&
               table_name == other.table_name &&
               local_sql == other.local_sql;
    }
};

struct FlyingUploadGlobalState : public duckdb::GlobalTableFunctionState {
    bool done = false;
    int64_t row_count = 0;

    duckdb::idx_t MaxThreads() const override {
        return 1;
    }
};

static duckdb::unique_ptr<duckdb::FunctionData> FlyingUploadBind(
    duckdb::ClientContext &context,
    duckdb::TableFunctionBindInput &input,
    duckdb::vector<duckdb::LogicalType> &return_types,
    duckdb::vector<duckdb::string> &names) {

    auto bind_data = duckdb::make_uniq<FlyingUploadBindData>();
    bind_data->server_addr = input.inputs[0].GetValue<duckdb::string>();
    bind_data->table_name = input.inputs[1].GetValue<duckdb::string>();
    bind_data->local_sql = input.inputs[2].GetValue<duckdb::string>();

    // Output schema: (table_name VARCHAR, row_count BIGINT)
    return_types.push_back(duckdb::LogicalType::VARCHAR);
    names.push_back("table_name");
    return_types.push_back(duckdb::LogicalType::BIGINT);
    names.push_back("row_count");

    return bind_data;
}

static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> FlyingUploadInit(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInitInput &input) {

    auto state = duckdb::make_uniq<FlyingUploadGlobalState>();
    auto &bind_data = input.bind_data->Cast<FlyingUploadBindData>();

    // Execute local query and send results to flyingduck via
    // flying_query on the server using CREATE TABLE AS.
    // This is the simplest working approach: ask the server to
    // create the table from a query result that we send as Arrow IPC.

    // Step 1: Run local query, get results
    auto &db = duckdb::DatabaseInstance::GetDatabase(context);
    duckdb::Connection local_conn(db);
    auto result = local_conn.Query(bind_data.local_sql);
    if (result->HasError()) {
        throw duckdb::IOException("Local query failed: " + result->GetError());
    }

    // Step 2: Materialize into a remote query.
    // Build a VALUES clause from the local result and execute it on the server.
    // This is not efficient for large data but works for the MVP.
    auto types = result->types;
    auto col_names = result->names;

    // Build CREATE TABLE + INSERT via VALUES
    std::string create_sql = "CREATE OR REPLACE TABLE " + bind_data.table_name + " AS SELECT * FROM (VALUES ";

    int64_t total_rows = 0;
    bool first_row = true;
    while (true) {
        auto chunk = result->Fetch();
        if (!chunk || chunk->size() == 0) break;

        for (duckdb::idx_t r = 0; r < chunk->size(); r++) {
            if (!first_row) create_sql += ", ";
            create_sql += "(";
            for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
                if (c > 0) create_sql += ", ";
                auto val = chunk->GetValue(c, r);
                if (val.IsNull()) {
                    create_sql += "NULL";
                } else if (types[c] == duckdb::LogicalType::VARCHAR) {
                    // Escape single quotes
                    auto str = val.ToString();
                    std::string escaped;
                    for (char ch : str) {
                        if (ch == '\'') escaped += "''";
                        else escaped += ch;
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

    // Add column aliases
    create_sql += ") AS t(";
    for (size_t i = 0; i < col_names.size(); i++) {
        if (i > 0) create_sql += ", ";
        create_sql += col_names[i];
    }
    create_sql += ")";

    // Step 3: Execute the CREATE TABLE on the server
    FdClient *client = fd_client_new(bind_data.server_addr.c_str());
    if (!client) {
        throw duckdb::IOException("Failed to connect to flyingduck");
    }

    FdResult *exec_result = fd_client_execute(client, create_sql.c_str());
    const char *err = fd_result_error(exec_result);
    if (err) {
        std::string msg(err);
        fd_result_free(exec_result);
        fd_client_free(client);
        throw duckdb::IOException("Upload failed: " + msg);
    }

    fd_result_free(exec_result);
    fd_client_free(client);

    state->row_count = total_rows;
    return state;
}

static void FlyingUploadExecute(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInput &data,
    duckdb::DataChunk &output) {

    auto &state = data.global_state->Cast<FlyingUploadGlobalState>();
    auto &bind_data = data.bind_data->Cast<FlyingUploadBindData>();

    if (state.done) {
        output.SetCardinality(0);
        return;
    }

    state.done = true;
    output.SetCardinality(1);
    output.SetValue(0, 0, duckdb::Value(bind_data.table_name));
    output.SetValue(1, 0, duckdb::Value::BIGINT(state.row_count));
}

// =========================================================================
// Arrow format conversion helpers
// =========================================================================

static duckdb::LogicalType ArrowFormatToDuckDB(const char *format) {
    if (!format) return duckdb::LogicalType::VARCHAR;
    std::string fmt(format);

    if (fmt == "b")   return duckdb::LogicalType::BOOLEAN;
    if (fmt == "c")   return duckdb::LogicalType::TINYINT;
    if (fmt == "s")   return duckdb::LogicalType::SMALLINT;
    if (fmt == "i")   return duckdb::LogicalType::INTEGER;
    if (fmt == "l")   return duckdb::LogicalType::BIGINT;
    if (fmt == "C")   return duckdb::LogicalType::UTINYINT;
    if (fmt == "S")   return duckdb::LogicalType::USMALLINT;
    if (fmt == "I")   return duckdb::LogicalType::UINTEGER;
    if (fmt == "L")   return duckdb::LogicalType::UBIGINT;
    if (fmt == "e")   return duckdb::LogicalType::FLOAT;
    if (fmt == "g")   return duckdb::LogicalType::DOUBLE;
    if (fmt == "u")   return duckdb::LogicalType::VARCHAR;
    if (fmt == "U")   return duckdb::LogicalType::VARCHAR;
    if (fmt == "tdD") return duckdb::LogicalType::DATE;
    if (fmt == "ttu") return duckdb::LogicalType::TIMESTAMP;
    if (fmt == "tsn:") return duckdb::LogicalType::TIMESTAMP_NS;
    if (fmt == "tsu:") return duckdb::LogicalType::TIMESTAMP;
    if (fmt == "tsm:") return duckdb::LogicalType::TIMESTAMP_MS;
    if (fmt == "tss:") return duckdb::LogicalType(duckdb::LogicalTypeId::TIMESTAMP_SEC);
    if (fmt == "z")   return duckdb::LogicalType::BLOB;

    return duckdb::LogicalType::VARCHAR;
}

static void CopyArrowToDuckDB(duckdb::Vector &vec, ArrowArray *array,
                               duckdb::idx_t count, const duckdb::LogicalType &type) {
    auto offset = static_cast<duckdb::idx_t>(array->offset);
    auto *validity = array->null_count > 0
        ? static_cast<const uint8_t *>(array->buffers[0]) : nullptr;

    if (validity) {
        auto &vmask = duckdb::FlatVector::Validity(vec);
        for (duckdb::idx_t i = 0; i < count; i++) {
            auto bit_idx = offset + i;
            if (!((validity[bit_idx / 8] >> (bit_idx % 8)) & 1)) {
                vmask.SetInvalid(i);
            }
        }
    }

    switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN: {
        auto *src = static_cast<const uint8_t *>(array->buffers[1]);
        auto *dst = duckdb::FlatVector::GetData<bool>(vec);
        for (duckdb::idx_t i = 0; i < count; i++) {
            auto bit_idx = offset + i;
            dst[i] = (src[bit_idx / 8] >> (bit_idx % 8)) & 1;
        }
        break;
    }
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::UTINYINT:
    case duckdb::LogicalTypeId::USMALLINT:
    case duckdb::LogicalTypeId::UINTEGER:
    case duckdb::LogicalTypeId::UBIGINT:
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
    case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::TIMESTAMP:
    case duckdb::LogicalTypeId::TIMESTAMP_NS:
    case duckdb::LogicalTypeId::TIMESTAMP_MS:
    case duckdb::LogicalTypeId::TIMESTAMP_SEC: {
        auto type_size = duckdb::GetTypeIdSize(type.InternalType());
        auto *src = static_cast<const uint8_t *>(array->buffers[1]) + offset * type_size;
        auto *dst = vec.GetData();
        memcpy(dst, src, count * type_size);
        break;
    }
    case duckdb::LogicalTypeId::VARCHAR: {
        auto *offsets = static_cast<const int32_t *>(array->buffers[1]);
        auto *data_buf = static_cast<const char *>(array->buffers[2]);
        auto *dst = duckdb::FlatVector::GetData<duckdb::string_t>(vec);
        for (duckdb::idx_t i = 0; i < count; i++) {
            auto start = offsets[offset + i];
            auto end = offsets[offset + i + 1];
            dst[i] = duckdb::StringVector::AddString(vec, data_buf + start, end - start);
        }
        break;
    }
    default: {
        auto &vmask = duckdb::FlatVector::Validity(vec);
        for (duckdb::idx_t i = 0; i < count; i++) {
            vmask.SetInvalid(i);
        }
        break;
    }
    }
}

// =========================================================================
// Register all bridge functions
// =========================================================================

void RegisterBridgeFunctions(duckdb::ExtensionLoader &loader) {
    // flying_query(addr, sql) -> streaming remote results
    duckdb::TableFunction flying_query(
        "flying_query",
        {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR},
        FlyingQueryExecute, FlyingQueryBind, FlyingQueryInit);
    flying_query.projection_pushdown = false;
    loader.RegisterFunction(flying_query);

    // flying_upload(addr, table_name, local_sql) -> (table_name, row_count)
    duckdb::TableFunction flying_upload(
        "flying_upload",
        {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
         duckdb::LogicalType::VARCHAR},
        FlyingUploadExecute, FlyingUploadBind, FlyingUploadInit);
    flying_upload.projection_pushdown = false;
    loader.RegisterFunction(flying_upload);
}

} // namespace flying
