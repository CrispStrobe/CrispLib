/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>
#include <crisp/prng.h>
#include <crisp/hex.h>
#include <crisp/json.h>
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
    static const cl_u8 seed_hex[] = {48, 48, 48, 49};
    cl_size written;
    int state;
    int i;

    if (cl_hex_decode(seed_hex, 4, bytes, 2, &written) != CL_OK || written != 2)
        return 1;
    state = bytes[0] * 256 + bytes[1];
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
    {
        static const cl_u8 encoded[] = "5b315d";
        if (cl_hex_decode(encoded, 6, bytes, 3, &written) != CL_OK ||
            cl_json_tokens(bytes, written, 2) != 2)
            return 1;
    }
    puts("C MODULES OK");
    return 0;
}
