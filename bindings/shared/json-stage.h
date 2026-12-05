/* SPDX-License-Identifier: MIT */
#ifndef CL_FRONTEND_JSON_STAGE_H
#define CL_FRONTEND_JSON_STAGE_H
#include <crisp/json.h>

/* One forward-only staging buffer per single-threaded interpreter or app.
 * Byte zero begins a document. A completed or rejected call discards it. */
static cl_u8 cl_front_json_bytes[127];
static int cl_front_json_used;

static int cl_front_json_put(long index, long byte)
{
    if (index == 0) cl_front_json_used = 0;
    if (index < 0 || index >= 127 || index != cl_front_json_used) {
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
    cl_front_json_used = 0;
    if (length < 0 || length > 127 || capacity < 0 || capacity > 12 ||
        (length != 0 && length != used)) return -4;
    return cl_json_tokens(cl_front_json_bytes, (cl_size)length, (int)capacity);
}
#endif
