/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SEARCH_H
#define CRISP_SEARCH_H

#include <crisp/types.h>

#if SHRT_MIN == (-32767 - 1) && SHRT_MAX == 32767
typedef signed short cl_i16;
#elif INT_MIN == (-32767 - 1) && INT_MAX == 32767
typedef signed int cl_i16;
#else
#error CrispLib search requires an exact signed 16-bit integer type
#endif
typedef char cl_i16_requires_two_bytes[(sizeof(cl_i16) == 2) ? 1 : -1];

#ifdef __cplusplus
extern "C" {
#endif

/* Search a nondecreasing sequence. Position and found must be distinct
 * writable outputs. A successful empty search writes position=0, found=0. */
cl_status cl_i16_lower_bound(const cl_i16 *values, cl_size length, cl_i16 key,
                             cl_size *position, cl_u8 *found);

/* For indexed readers: inspect the element at midpoint of [lo,hi), lo < hi,
 * and pass that element to step. Stop when lo == hi. */
cl_size cl_search_midpoint(cl_size lo, cl_size hi);
cl_status cl_i16_search_step(cl_size *lo, cl_size *hi, cl_i16 sample, cl_i16 key);

#ifdef __cplusplus
}
#endif
#endif
