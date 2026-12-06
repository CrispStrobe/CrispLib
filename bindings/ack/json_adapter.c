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

void cljsontokenfield(const cl_u8 *source, int length, int tokenindex, int field,
                      int *result)
{
    if (length < 0 || length > CL_JSON_MAX_BYTES) {
        *result = CL_JSON_RANGE;
        return;
    }
    *result = cl_json_token_field(source, (cl_size)length, tokenindex, field);
}

/* BASIC passes integer references in reverse order. The caller supplies
 * length accessible array elements, which need packing before the C call. */
static int pack(const int *source, int n, cl_u8 *bytes)
{
    int i;
    if (n < 0 || n > CL_JSON_MAX_BYTES)
        return CL_JSON_RANGE;
    for (i = 0; i < n; ++i) {
        if (source[i] < 0 || source[i] > 255)
            return CL_JSON_INVALID;
        bytes[i] = (cl_u8)source[i];
    }
    return 0;
}

void clbjson(int *result, const int *capacity, const int *length,
             const int *source)
{
    cl_u8 bytes[CL_JSON_MAX_BYTES];
    int n = *length;
    int cap = *capacity;
    int error;

    if (cap < 0 || cap > CL_JSON_MAX_TOKENS) {
        *result = CL_JSON_RANGE;
        return;
    }
    error = pack(source, n, bytes);
    *result = error ? error : cl_json_tokens(bytes, (cl_size)n, cap);
}

void clbjfield(int *result, const int *field, const int *tokenindex,
               const int *length, const int *source)
{
    cl_u8 bytes[CL_JSON_MAX_BYTES];
    int n = *length;
    int index = *tokenindex;
    int selector = *field;
    int error;

    if (index < 0 || index >= CL_JSON_MAX_TOKENS ||
        selector < CL_JSON_FIELD_KIND || selector > CL_JSON_FIELD_CHILDREN) {
        *result = CL_JSON_RANGE;
        return;
    }
    error = pack(source, n, bytes);
    *result = error ? error : cl_json_token_field(bytes, (cl_size)n, index, selector);
}
