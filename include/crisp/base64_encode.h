/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASE64_ENCODE_H
#define CRISP_BASE64_ENCODE_H

#include <crisp/types.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CL_INSUFFICIENT_CAPACITY 2

/* Encode bytes as standard padded ASCII Base64, without a terminator.
 * src and dst may have identical start addresses or disjoint active ranges.
 * Pass a separate writable count. On failure, dst is preserved and the
 * count is zero. An unrepresentable encoded length is a capacity failure. */
cl_status cl_base64_encode(const cl_u8 *src, cl_size length,
                           cl_u8 *dst, cl_size capacity, cl_size *written);

#ifdef __cplusplus
}
#endif
#endif
