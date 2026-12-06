/* SPDX-License-Identifier: MIT */
#ifndef CL_FRONTEND_HEX_ENCODE_STAGE_H
#define CL_FRONTEND_HEX_ENCODE_STAGE_H
#include <crisp/hex_encode.h>

/* A fresh request starts at offset zero. Explicitly reset with put(-1,0)
 * for an empty input. In-place expansion uses 126 bytes for up to 63 input bytes. */
static cl_u8 cl_front_hex_encode_buffer[126];
static int cl_front_hex_encode_used;
static int cl_front_hex_encode_final;

static void cl_front_hex_encode_reset(void)
{
    cl_front_hex_encode_used = 0;
    cl_front_hex_encode_final = 0;
}

static int cl_front_hex_encode_put(long index, long byte)
{
    if (index == 0 || (index == -1 && byte == 0)) {
        cl_front_hex_encode_reset();
        if (index == -1) return 0;
    }
    if (cl_front_hex_encode_final || index < 0 ||
        index >= 63 || index != cl_front_hex_encode_used) {
        cl_front_hex_encode_used = -1;
        return -4;
    }
    if (byte < 0 || byte > 255) {
        cl_front_hex_encode_used = -1;
        return -1;
    }
    cl_front_hex_encode_buffer[cl_front_hex_encode_used++] = (cl_u8)byte;
    return 0;
}

static int cl_front_hex_encode_read(long capacity, long field)
{
    cl_size written;
    cl_status status;
    if (cl_front_hex_encode_used < 0 || capacity < 0 || capacity > 126 || field < -1 || field > 125)
        return -4;
    if (!cl_front_hex_encode_final) {
        status = cl_hex_encode(cl_front_hex_encode_buffer, (cl_size)cl_front_hex_encode_used,
                                  cl_front_hex_encode_buffer, (cl_size)capacity, &written);
        if (status == CL_INSUFFICIENT_CAPACITY) return -2;
        if (status != CL_OK) return -1;
        cl_front_hex_encode_used = (int)written;
        cl_front_hex_encode_final = 1;
    }
    if (capacity < cl_front_hex_encode_used) return -2;
    if (field == -1) return cl_front_hex_encode_used;
    if (field >= cl_front_hex_encode_used) return -3;
    return cl_front_hex_encode_buffer[field];
}
#endif
