/* SPDX-License-Identifier: MIT */
#include <crisp/search.h>

#include "search_range.h"

void clsearch(const int *values, int length, int key,
              int *position, int *found, int *status)
{
    cl_i16 narrow[16];
    cl_size result;
    cl_u8 present;
    int i;

    *status = CL_INVALID_ARGUMENT;
    if (length < 0 || length > 16 || !valid_i16(key))
        return;
    for (i = 0; i < length; ++i) {
        if (!valid_i16(values[i]))
            return;
        narrow[i] = (cl_i16)values[i];
    }
    *status = cl_i16_lower_bound(narrow, (cl_size)length, (cl_i16)key,
                                 &result, &present);
    if (*status == CL_OK) {
        *position = (int)result;
        *found = (int)present;
    }
}
