/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>
#include <crisp/prng.h>
#include <crisp/search.h>
#include <crisp/sort.h>
#include <stdio.h>

int main(void)
{
    cl_i16 samples[3];
    cl_u8 bytes[3];
    cl_u16 crc;
    cl_u8 found;
    cl_size position;
    int state = 1;
    int i;

    for (i = 0; i < 3; ++i) {
        state = cl_prng_next(state);
        samples[i] = (cl_i16)state;
    }
    if (cl_sort_i16(samples, 3, 0, 3) != CL_OK ||
        cl_i16_lower_bound(samples, 3, 5826, &position, &found) != CL_OK ||
        position != 1 || found != 1)
        return 1;
    for (i = 0; i < 3; ++i)
        bytes[i] = (cl_u8)samples[i];
    if (cl_crc16(bytes, 3, &crc) != CL_OK || crc != 0x56bd)
        return 1;
    puts("C MODULES OK");
    return 0;
}
