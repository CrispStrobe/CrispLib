/* SPDX-License-Identifier: MIT */
#include <crisp/search.h>

int main(void)
{
    static const cl_i16 a[] = {(-32767 - 1), -7, -7, 9, 32767};
    cl_size index = 99, lo = 3, hi = 2, maximum = (cl_size)-1;
    cl_u8 found = 71;

    if (cl_i16_lower_bound(NULL, 1, 0, &index, &found) != CL_INVALID_ARGUMENT ||
        index != 99 || found != 71)
        return 1;
    if (cl_i16_lower_bound(a, maximum, 0, &index, &found) != CL_INVALID_ARGUMENT ||
        index != 99 || found != 71)
        return 2;
    if (cl_i16_lower_bound(a, 5, 0, NULL, &found) != CL_INVALID_ARGUMENT ||
        found != 71 || cl_i16_lower_bound(a, 5, 0, &index, NULL) != CL_INVALID_ARGUMENT ||
        index != 99)
        return 3;
    if (cl_i16_lower_bound(NULL, 0, 0, &index, &found) != CL_OK || index != 0 || found)
        return 4;
    if (cl_i16_lower_bound(a, 5, -7, &index, &found) != CL_OK || index != 1 || !found)
        return 5;
    if (cl_i16_lower_bound(a, 5, 8, &index, &found) != CL_OK || index != 3 || found)
        return 6;
    if (cl_search_midpoint(maximum - 3, maximum) != maximum - 2)
        return 7;
    if (cl_i16_search_step(&lo, &hi, 0, 0) != CL_INVALID_ARGUMENT ||
        cl_i16_search_step(&hi, &hi, 0, 0) != CL_INVALID_ARGUMENT ||
        cl_i16_search_step(NULL, &hi, 0, 0) != CL_INVALID_ARGUMENT || lo != 3 || hi != 2)
        return 8;
    lo = maximum - 1; hi = maximum;
    if (cl_i16_search_step(&lo, &hi, -1, 0) != CL_OK || lo != maximum || hi != maximum)
        return 9;
    return 0;
}
