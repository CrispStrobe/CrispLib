/* SPDX-License-Identifier: MIT */
#ifndef CL_FRONTEND_JSON_STAGE_H
#define CL_FRONTEND_JSON_STAGE_H
#include <crisp/json.h>

/* One forward-only staging buffer per single-threaded interpreter or app.
 * Byte zero begins a document. A successful count permits token lookup
 * until the next put or count. */
static cl_u8 cl_front_json_bytes[CL_JSON_MAX_BYTES];
static int cl_front_json_last_length = -1;
static int cl_front_json_used;

/* A host that runs several programs in one process resets before each run. */
#define CL_FRONT_JSON_RESET() do { cl_front_json_used = 0; cl_front_json_last_length = -1; } while (0)

static int cl_front_json_put(long index, long byte)
{
    cl_front_json_last_length = -1;
    if (index == 0) cl_front_json_used = 0;
    if (index < 0 || index >= CL_JSON_MAX_BYTES || index != cl_front_json_used) {
        cl_front_json_used = 0;
        return -4;
    }
    if (byte < 0 || byte > 255) {
        cl_front_json_used = 0;
        return -1;
    }
    cl_front_json_bytes[cl_front_json_used++] = (cl_u8)byte;
    return 0;
}

static int cl_front_json_tokens(long length, long capacity)
{
    int used = cl_front_json_used;
    int result;
    cl_front_json_used = 0;
    cl_front_json_last_length = -1;
    if (length < 0 || length > CL_JSON_MAX_BYTES || capacity < 0 || capacity > CL_JSON_MAX_TOKENS ||
        (length != 0 && length != used)) return -4;
    result = cl_json_tokens(cl_front_json_bytes, (cl_size)length, (int)capacity);
    if (result >= 0) cl_front_json_last_length = (int)length;
    return result;
}

static int cl_front_json_field(long index, long field)
{
    if (cl_front_json_last_length < 0 || index < 0 || index >= CL_JSON_MAX_TOKENS ||
        field < 0 || field > 3) return CL_JSON_RANGE;
    return cl_json_token_field(cl_front_json_bytes, (cl_size)cl_front_json_last_length,
                               (int)index, (int)field);
}
#endif
