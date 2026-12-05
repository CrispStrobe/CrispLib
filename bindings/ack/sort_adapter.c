/* SPDX-License-Identifier: MIT */
#include <crisp/sort.h>
#include "search_range.h"

/* ACK Pascal and Modula-2 pass scalars by value and arrays by reference. */
void clsort(int *values, int count, int first, int limit, int *status)
{
    cl_i16 block[16];
    int i;

    *status = CL_INVALID_ARGUMENT;
    if (count < 0 || first < 0 || limit < 0 ||
        count > 16 || first > limit || limit > count)
        return;
    for (i = 0; i < count; ++i) {
        if (!valid_i16(values[i]))
            return;
        block[i] = (cl_i16)values[i];
    }
    *status = cl_sort_i16(block, (cl_size)count, (cl_size)first, (cl_size)limit);
    if (*status == CL_OK) {
        for (i = first; i < limit; ++i)
            values[i] = block[i];
    }
}

/* BASIC CALL pushes references in source order. The first array element
 * addresses the fixed contiguous INTEGER block declared by the caller. */
void clbsort(int *status, const int *limit, const int *first, const int *count,
             int *values)
{
    clsort(values, *count, *first, *limit, status);
}
