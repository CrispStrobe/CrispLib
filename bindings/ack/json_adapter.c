/* SPDX-License-Identifier: MIT */
#include <crisp/json.h>
#include "json-abi.h"

void cljsontokens(const cl_u8 *source, int length, int capacity, int *result)
{
    if (length < 0 || length > CL_JSON_MAX_BYTES) {
        *result = CL_JSON_RANGE;
        return;
    }
    *result = cl_json_tokens(source, (cl_size)length, capacity);
}

/* BASIC passes integer references in reverse order. The caller supplies
 * length accessible array elements, which need packing before the C call. */
void clbjson(int *result, const int *capacity, const int *length,
             const int *source)
{
    cl_u8 bytes[CL_JSON_MAX_BYTES];
    int n = *length;
    int cap = *capacity;
    int i;

    if (n < 0 || n > CL_JSON_MAX_BYTES || cap < 0 || cap > CL_JSON_MAX_TOKENS) {
        *result = CL_JSON_RANGE;
        return;
    }
    for (i = 0; i < n; ++i) {
        if (source[i] < 0 || source[i] > 255) {
            *result = CL_JSON_INVALID;
            return;
        }
        bytes[i] = (cl_u8)source[i];
    }
    *result = cl_json_tokens(bytes, (cl_size)n, cap);
}
