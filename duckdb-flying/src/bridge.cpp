#include "flying_extension.hpp"
#include "flyingduck_client.h"

#include "duckdb/function/table_function.hpp"
#include "duckdb/common/arrow/arrow.hpp"

#include <cstring>

namespace flying {

// ---- Forward declarations ----
static duckdb::LogicalType ArrowFormatToDuckDB(const char *format);
static void CopyArrowToDuckDB(duckdb::Vector &vec, ArrowArray *array,
                               duckdb::idx_t count, const duckdb::LogicalType &type);

// ---- Bind data ----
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

// ---- Global state ----
struct FlyingQueryGlobalState : public duckdb::GlobalTableFunctionState {
    FdClient *client = nullptr;
    FdResult *result = nullptr;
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
        if (result) {
            fd_result_free(result);
        }
        if (client) {
            fd_client_free(client);
        }
    }

    duckdb::idx_t MaxThreads() const override {
        return 1;
    }
};

// ---- Bind: connect, probe schema ----
static duckdb::unique_ptr<duckdb::FunctionData> FlyingQueryBind(
    duckdb::ClientContext &context,
    duckdb::TableFunctionBindInput &input,
    duckdb::vector<duckdb::LogicalType> &return_types,
    duckdb::vector<duckdb::string> &names) {

    auto bind_data = duckdb::make_uniq<FlyingQueryBindData>();
    bind_data->server_addr = input.inputs[0].GetValue<duckdb::string>();
    bind_data->remote_sql = input.inputs[1].GetValue<duckdb::string>();

    // Connect and probe schema via LIMIT 0
    FdClient *client = fd_client_new(bind_data->server_addr.c_str());
    if (!client) {
        throw duckdb::IOException("Failed to connect to flyingduck at " + bind_data->server_addr);
    }

    auto probe_sql = "SELECT * FROM (" + bind_data->remote_sql + ") AS __probe LIMIT 0";
    FdResult *probe_result = fd_client_execute(client, probe_sql.c_str());

    const char *err = fd_result_error(probe_result);
    if (err) {
        std::string msg(err);
        fd_result_free(probe_result);
        fd_client_free(client);
        throw duckdb::IOException("Schema probe failed: " + msg);
    }

    // Extract schema via Arrow C Data Interface
    ArrowArrayStream stream;
    memset(&stream, 0, sizeof(stream));
    int rc = fd_result_to_arrow_stream(probe_result, &stream);

    if (rc == 0 && stream.get_schema) {
        ArrowSchema schema;
        memset(&schema, 0, sizeof(schema));
        if (stream.get_schema(&stream, &schema) == 0) {
            for (int64_t i = 0; i < schema.n_children; i++) {
                auto *child = schema.children[i];
                names.push_back(child->name ? child->name : "column_" + std::to_string(i));
                return_types.push_back(ArrowFormatToDuckDB(child->format));
            }
            if (schema.release) {
                schema.release(&schema);
            }
        }
        if (stream.release) {
            stream.release(&stream);
        }
    }

    if (return_types.empty()) {
        // Fallback: run actual query to discover schema
        FdResult *actual = fd_client_execute(client, bind_data->remote_sql.c_str());
        err = fd_result_error(actual);
        if (err) {
            std::string msg(err);
            fd_result_free(actual);
            fd_client_free(client);
            throw duckdb::IOException("Query failed: " + msg);
        }

        ArrowArrayStream astream;
        memset(&astream, 0, sizeof(astream));
        rc = fd_result_to_arrow_stream(actual, &astream);
        if (rc == 0 && astream.get_schema) {
            ArrowSchema aschema;
            memset(&aschema, 0, sizeof(aschema));
            if (astream.get_schema(&astream, &aschema) == 0) {
                for (int64_t i = 0; i < aschema.n_children; i++) {
                    auto *child = aschema.children[i];
                    names.push_back(child->name ? child->name : "column_" + std::to_string(i));
                    return_types.push_back(ArrowFormatToDuckDB(child->format));
                }
                if (aschema.release) {
                    aschema.release(&aschema);
                }
            }
            if (astream.release) {
                astream.release(&astream);
            }
        }
        fd_result_free(actual);
    }

    if (return_types.empty()) {
        return_types.push_back(duckdb::LogicalType::VARCHAR);
        names.push_back("result");
    }

    bind_data->types = return_types;
    bind_data->names = names;

    fd_result_free(probe_result);
    fd_client_free(client);

    return bind_data;
}

// ---- Init: execute actual query ----
static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> FlyingQueryInit(
    duckdb::ClientContext &context,
    duckdb::TableFunctionInitInput &input) {

    auto state = duckdb::make_uniq<FlyingQueryGlobalState>();
    auto &bind_data = input.bind_data->Cast<FlyingQueryBindData>();

    state->client = fd_client_new(bind_data.server_addr.c_str());
    if (!state->client) {
        throw duckdb::IOException("Failed to connect to flyingduck");
    }

    state->result = fd_client_execute(state->client, bind_data.remote_sql.c_str());
    const char *err = fd_result_error(state->result);
    if (err) {
        throw duckdb::IOException("Remote query failed: " + std::string(err));
    }

    memset(&state->arrow_stream, 0, sizeof(state->arrow_stream));
    int rc = fd_result_to_arrow_stream(state->result, &state->arrow_stream);
    if (rc != 0) {
        throw duckdb::IOException("Failed to get arrow stream from result");
    }
    state->stream_initialized = true;

    return state;
}

// ---- Execute: fetch batches from arrow stream ----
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

    // Get next batch
    memset(&state.current_batch, 0, sizeof(state.current_batch));
    int rc = state.arrow_stream.get_next(&state.arrow_stream, &state.current_batch);
    if (rc != 0) {
        state.finished = true;
        output.SetCardinality(0);
        return;
    }

    if (!state.current_batch.release) {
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
        auto &vec = output.data[col];
        auto *arrow_array = state.current_batch.children[col];
        CopyArrowToDuckDB(vec, arrow_array, n_rows, bind_data.types[col]);
    }
}

// ---- Arrow format string → DuckDB LogicalType ----
static duckdb::LogicalType ArrowFormatToDuckDB(const char *format) {
    if (!format) {
        return duckdb::LogicalType::VARCHAR;
    }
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

// ---- Copy Arrow array → DuckDB Vector ----
static void CopyArrowToDuckDB(duckdb::Vector &vec, ArrowArray *array,
                               duckdb::idx_t count, const duckdb::LogicalType &type) {
    auto offset = static_cast<duckdb::idx_t>(array->offset);
    auto *validity = array->null_count > 0 ? static_cast<const uint8_t *>(array->buffers[0]) : nullptr;

    if (validity) {
        auto &vmask = duckdb::FlatVector::Validity(vec);
        for (duckdb::idx_t i = 0; i < count; i++) {
            auto bit_idx = offset + i;
            bool is_valid = (validity[bit_idx / 8] >> (bit_idx % 8)) & 1;
            if (!is_valid) {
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
            auto len = end - start;
            dst[i] = duckdb::StringVector::AddString(vec, data_buf + start, len);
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

// ---- Register ----
void RegisterBridgeFunctions(duckdb::ExtensionLoader &loader) {
    duckdb::TableFunction flying_query(
        "flying_query",
        {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR},
        FlyingQueryExecute,
        FlyingQueryBind,
        FlyingQueryInit
    );
    flying_query.projection_pushdown = false;

    loader.RegisterFunction(flying_query);
}

} // namespace flying
