/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SORT_H
#define CRISP_SORT_H

/* ABI v1 defines cl_i16 in this public header. */
#include <crisp/search.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CL_SORT_MAX_COUNT 32767

/* Sort [first, limit) in ascending signed order. NULL is valid only for
 * count == 0. A rejected call leaves all elements intact. */
cl_status cl_sort_i16(cl_i16 *values, cl_size count, cl_size first, cl_size limit);

/* Ordering primitive for frontends that own the representation of the array.
 * Callers validate signed-16 range before passing either element. */
int cl_sort_i16_after(int left, int right);

#ifdef __cplusplus
}
#endif
#endif
