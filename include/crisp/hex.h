/* SPDX-License-Identifier: MIT */
#ifndef CRISP_HEX_H
#define CRISP_HEX_H
#include <crisp/types.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CL_INSUFFICIENT_CAPACITY 2

/* Convert ASCII character codes; return -1 for any non-hexadecimal code. */
int cl_hex_digit(int code);
int cl_hex_pair(int high, int low);

/* Decode exactly length input bytes; no terminator is read or written.
 * On success *written is length/2; on failure it is zero, and dst is
 * unchanged. written must be a separate writable object. Null buffers
 * are permitted when their respective length or capacity is zero.
 * Exact in-place decoding is supported. Other overlap between the input
 * and the bytes to be written is rejected. */
cl_status cl_hex_decode(const cl_u8 *src, cl_size length,
                        cl_u8 *dst, cl_size capacity, cl_size *written);

#ifdef __cplusplus
}
#endif
#endif
