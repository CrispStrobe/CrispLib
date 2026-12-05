/* SPDX-License-Identifier: MIT */
#include <crisp/bcd_decode.h>
#include <crisp/sort.h>

int main(void)
{
    cl_i16 values[3];
    values[0] = (cl_i16)crisp_bcd_decode(0x59);
    values[1] = (cl_i16)crisp_bcd_decode(0x07);
    values[2] = (cl_i16)crisp_bcd_decode(0x42);
    if (cl_sort_i16(values, 3, 0, 3) != CL_OK)
        return 1;
    return values[0] != 7 || values[1] != 42 || values[2] != 59;
}
