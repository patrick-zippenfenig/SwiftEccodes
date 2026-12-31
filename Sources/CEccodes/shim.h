#include <eccodes.h>

// Older system packages predate the single-precision API.
static inline int swift_eccodes_get_float_values(const codes_handle *handle, float *values, size_t *count) {
#if ECCODES_VERSION >= 23000
    return codes_get_float_array(handle, "values", values, count);
#else
    return CODES_NOT_IMPLEMENTED;
#endif
}
