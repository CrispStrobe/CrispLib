/* SPDX-License-Identifier: MIT */
#include <crisp/sort.h>

int main(void)
{
    cl_i16 values[] = {100, 32767, -3, (-32767 - 1), -3, -100};
    cl_size oversized = (cl_size)CL_SORT_MAX_COUNT + 1;
    if (cl_sort_i16(NULL, 0, 0, 0) != CL_OK ||
        cl_sort_i16(NULL, 1, 0, 0) != CL_INVALID_ARGUMENT ||
        cl_sort_i16(values, 6, 5, 4) != CL_INVALID_ARGUMENT ||
        cl_sort_i16(values, 6, 0, 7) != CL_INVALID_ARGUMENT ||
        cl_sort_i16(values, oversized, 0, 1) != CL_INVALID_ARGUMENT)
        return 1;
    if (values[0] != 100 || values[1] != 32767 || values[2] != -3 ||
        values[3] != (-32767 - 1) || values[4] != -3 || values[5] != -100)
        return 2;
    if (cl_sort_i16(values, 6, 1, 5) != CL_OK)
        return 3;
    if (values[0] != 100 || values[1] != (-32767 - 1) || values[2] != -3 ||
        values[3] != -3 || values[4] != 32767 || values[5] != -100)
        return 4;
    return 0;
}
