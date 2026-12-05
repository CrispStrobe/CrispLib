/* SPDX-License-Identifier: MIT */
#include <crisp/sort.h>

int main(int argc, char **argv)
{
    cl_i16 values[3];
    if (argc < 2)
        return 2;
    values[0] = (cl_i16)(unsigned char)argv[1][0];
    values[1] = -1;
    values[2] = 0;
#ifdef WITH_SORT
    if (cl_sort_i16(values, 3, 0, 3) != CL_OK)
        return 3;
#endif
    return values[0] + 1;
}
