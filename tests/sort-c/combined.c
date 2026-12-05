/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>
#include <crisp/search.h>
#include <crisp/sort.h>

int main(void)
{
    cl_i16 values[] = {90, 4, -2, 4, 1, -90};
    /* The published CRC check uses ASCII octets regardless of the host charset. */
    static const cl_u8 digits[] = {49, 50, 51, 52, 53, 54, 55, 56, 57};
    cl_size pos;
    cl_u8 found;
    cl_u16 crc;
    if (cl_sort_i16(values, 6, 1, 5) != CL_OK || values[0] != 90 || values[5] != -90)
        return 1;
    if (cl_i16_lower_bound(values + 1, 4, 4, &pos, &found) != CL_OK || pos != 2 || !found)
        return 2;
    return cl_crc16(digits, sizeof(digits), &crc) != CL_OK || crc != 0x29b1;
}
