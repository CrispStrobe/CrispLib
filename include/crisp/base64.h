/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASE64_H
#define CRISP_BASE64_H

#include <crisp/types.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CL_INSUFFICIENT_CAPACITY 2

/* Decode canonical, padded standard Base64 without whitespace. Counts are
 * bytes. On success, write only the decoded prefix. On failure preserve dst
 * and set *written to zero. The count must be a separate writable object.
 * A null buffer is allowed when its corresponding length or capacity is zero.
 * Exact in-place decoding and disjoint active ranges are supported. */
cl_status cl_base64_decode(const cl_u8 *src, cl_size length,
                           cl_u8 *dst, cl_size capacity, cl_size *written);

#ifdef __cplusplus
}
#endif
#endif
