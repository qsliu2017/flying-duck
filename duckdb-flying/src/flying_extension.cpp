#include "flying_extension.hpp"

namespace flying {

static void LoadInternal(duckdb::ExtensionLoader &loader) {
    RegisterBridgeFunctions(loader);
}

} // namespace flying

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(flying, loader) {
    flying::LoadInternal(loader);
}

}
