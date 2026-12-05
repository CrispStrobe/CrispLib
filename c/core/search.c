/* SPDX-License-Identifier: MIT */
#include <crisp/search.h>

cl_size cl_search_midpoint(cl_size lo, cl_size hi)
{
    return lo + (hi - lo) / 2;
}

static void narrow(cl_size *lo, cl_size *hi, cl_size mid, cl_i16 sample, cl_i16 key)
{
    if (sample < key)
        *lo = mid + 1;
    else
        *hi = mid;
}

cl_status cl_i16_search_step(cl_size *lo, cl_size *hi, cl_i16 sample, cl_i16 key)
{
    if (lo == NULL || hi == NULL || lo == hi || *lo >= *hi)
        return CL_INVALID_ARGUMENT;
    narrow(lo, hi, cl_search_midpoint(*lo, *hi), sample, key);
    return CL_OK;
}

cl_status cl_i16_lower_bound(const cl_i16 *values, cl_size length, cl_i16 key,
                             cl_size *position, cl_u8 *found)
{
    cl_size lo = 0;
    cl_size hi = length;
    cl_size mid;
    if (position == NULL || found == NULL || (values == NULL && length != 0) ||
        length > (cl_size)-1 / sizeof(cl_i16))
        return CL_INVALID_ARGUMENT;
    while (lo < hi) {
        mid = cl_search_midpoint(lo, hi);
        narrow(&lo, &hi, mid, values[mid], key);
    }
    *found = (cl_u8)(lo < length && values[lo] == key);
    *position = lo;
    return CL_OK;
}
