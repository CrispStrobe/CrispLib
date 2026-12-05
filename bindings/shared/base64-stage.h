/* SPDX-License-Identifier: MIT */
#ifndef CL_FRONTEND_BASE64_STAGE_H
#define CL_FRONTEND_BASE64_STAGE_H
#include <crisp/base64.h>

/* A fresh request starts at offset zero. Explicitly reset with put(-1,0)
 * for an empty input. After finalization the same storage holds the result. */
static cl_u8 cl_front_base64_buffer[124];
static int cl_front_base64_used;
static int cl_front_base64_final;

static void cl_front_base64_reset(void)
{
    cl_front_base64_used = 0;
    cl_front_base64_final = 0;
}

static int cl_front_base64_put(long index, long byte)
{
    if (index == 0 || (index == -1 && byte == 0)) {
        cl_front_base64_reset();
        if (index == -1) return 0;
    }
    if (cl_front_base64_final || index < 0 ||
        index >= (long)sizeof(cl_front_base64_buffer) || index != cl_front_base64_used) {
        cl_front_base64_used = -1;
        return -4;
    }
    if (byte < 0 || byte > 255) {
        cl_front_base64_used = -1;
        return -1;
    }
    cl_front_base64_buffer[cl_front_base64_used++] = (cl_u8)byte;
    return 0;
}

static int cl_front_base64_read(long capacity, long field)
{
    cl_size written;
    cl_status status;
    if (cl_front_base64_used < 0 || capacity < 0 || capacity > 93 || field < -1 || field > 92)
        return -4;
    if (!cl_front_base64_final) {
        status = cl_base64_decode(cl_front_base64_buffer, (cl_size)cl_front_base64_used,
                                  cl_front_base64_buffer, (cl_size)capacity, &written);
        if (status == CL_INSUFFICIENT_CAPACITY) return -2;
        if (status != CL_OK) return -1;
        cl_front_base64_used = (int)written;
        cl_front_base64_final = 1;
    }
    if (capacity < cl_front_base64_used) return -2;
    if (field == -1) return cl_front_base64_used;
    if (field >= cl_front_base64_used) return -3;
    return cl_front_base64_buffer[field];
}
#endif
